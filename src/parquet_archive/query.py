import json
import operator
import posixpath
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone as dt_timezone
from decimal import Decimal
from functools import reduce

import polars as pl
import polars.selectors as cs

from django.conf import settings
from django.core.exceptions import FieldDoesNotExist, ValidationError
from django.db import models
from django.db.models.constants import LOOKUP_SEP
from django.utils import timezone
from django.utils.text import smart_split, unescape_string_literal

from parquet_archive.conf import get_storage
from parquet_archive.schema import (
    DECIMAL_TYPE_REGEX, MAX_DECIMAL_DIGITS, index_value, model_folder, polars_type_for_field, sort_newest_first,
    start_of_day, to_polars_schema
)

try:
    from botocore.exceptions import BotoCoreError, ClientError
    from storages.backends.s3boto3 import S3Boto3Storage
    S3_ERRORS = (BotoCoreError, ClientError)
except ImportError:  # The s3 extra is optional
    S3Boto3Storage, S3_ERRORS = None, ()


def _value_field(field):
    """Field that converts the values: a GeneratedField leaves them as they are."""
    return field.output_field if isinstance(field, models.GeneratedField) else field


def _exact(column, value):
    return column.is_null() if value is None else column == value


def _isnull(column, value):
    return column.is_null() if value else column.is_not_null()


def _contains(column, value):
    return column.str.contains(value, literal=True)


def _startswith(column, value):
    return column.str.starts_with(value)


def _endswith(column, value):
    return column.str.ends_with(value)


OPERATORS = {
    'exact': _exact,
    'gt': operator.gt,
    'gte': operator.ge,
    'lt': operator.lt,
    'lte': operator.le,
    'in': pl.Expr.is_in,
    'isnull': _isnull,
}

# (function, ignore_case)
TEXT_OPERATORS = {
    'iexact': (operator.eq, True),
    'contains': (_contains, False),
    'icontains': (_contains, True),
    'startswith': (_startswith, False),
    'istartswith': (_startswith, True),
    'endswith': (_endswith, False),
    'iendswith': (_endswith, True),
}

# The prefixes of ModelAdmin.search_fields
SEARCH_PREFIXES = {'^': 'istartswith', '=': 'iexact', '@': 'icontains'}

# Source file of each row
FILE_COLUMN = '_parquet_archive_file'

# A missing file is an OSError in the Django storage and a polars error on S3, where listing the folder is a boto3 error
READ_ERRORS = (OSError, pl.exceptions.PolarsError, *S3_ERRORS)

# to_python() of a value written before the field changed type
CONVERSION_ERRORS = (ValidationError, ValueError, TypeError)

# Attributes of the instances (see ArchiveQuery._instances)
RAW_VALUES = '_parquet_archive_raw_values'
EXTRA_COLUMNS = '_parquet_archive_extra_columns'

# Text of the fields that are now a number or a boolean (see ArchiveFolder._align_types)
RAW_TEXT_PREFIX = '_parquet_archive_text:'

# What BooleanField.to_python accepts, and the text polars writes for a boolean
BOOLEAN_TEXT = {
    'true': True, 'True': True, 't': True, '1': True, 'false': False, 'False': False, 'f': False, '0': False
}


class UnsupportedLookup(Exception):
    """Admin lookup that cannot be applied to the archive columns."""


class ArchiveFolder:
    """Archive parquet files of a model: those in its folder and in its subfolders (older daily folders)."""

    def __init__(self, model, schema=None):
        self.model = model
        self.storage = get_storage()
        self.folder = model_folder(model)
        self.is_s3 = S3Boto3Storage is not None and isinstance(self.storage, S3Boto3Storage)
        # Columns of every read, empty in the files without them
        self.schema = schema

    def paths(self):
        # NOTE: On S3 exists() of a folder is always false, and listdir() of an empty one does not fail
        if not self.is_s3 and not self.storage.exists(self.folder):
            return []

        subfolders, files = self.storage.listdir(self.folder)
        paths = list(files)
        for subfolder in subfolders:
            _, files = self.storage.listdir(f'{self.folder}/{subfolder}')
            paths += [f'{subfolder}/{file}' for file in files]
        return sort_newest_first(path for path in paths if path.endswith('.parquet'))

    def sources(self, paths):
        """What read() takes for each path: on S3 the URL in the bucket, otherwise the path itself."""
        if not self.is_s3:
            return list(paths)
        return [
            f's3://{self.storage.bucket_name}/{posixpath.join(self.storage.location, self.folder, path)}'
            for path in paths
        ]

    def load(self, paths=None):
        """LazyFrame of the files of the paths, from newest to oldest, or of every file of the folder without them."""
        return self.read(self.sources(self.paths() if paths is None else sort_newest_first(paths)))

    def read_schema(self, path):
        """Columns of one file, read from its footer."""
        source = self.sources([path])[0]
        if self.is_s3:
            return pl.scan_parquet(source, storage_options=_s3_storage_options(self.storage)).collect_schema()
        with self.storage.open(f'{self.folder}/{source}', 'rb') as parquet_file:
            return pl.read_parquet_schema(parquet_file)

    def read(self, sources):
        """
        LazyFrame of the files, whose column types are joined into one that fits
        all of them (e.g. the decimal with more digits, or text). On S3 polars
        reads from the bucket only the parts the query needs.
        """
        if not sources:
            return self._align_types(
                pl.LazyFrame(schema={**(self.schema or _model_schema(self.model)), FILE_COLUMN: pl.String})
            )

        frames = [self._align_types(self._read_file(source)) for source in sources]
        if self.schema is None:
            return pl.concat(frames, how='diagonal_relaxed')
        schema = {**self.schema, FILE_COLUMN: pl.String}
        # NOTE: The empty frame makes every column of the schema exist without forcing its types on the files. Aligned
        # too, since the newest file may have a datetime column without time zone
        empty = self._align_types(pl.LazyFrame(schema=schema))
        return pl.concat([empty, *frames], how='diagonal_relaxed').select(*schema, cs.starts_with(RAW_TEXT_PREFIX))

    def _read_file(self, source):
        if self.is_s3:
            return pl.scan_parquet(
                source, storage_options=_s3_storage_options(self.storage), include_file_paths=FILE_COLUMN
            )
        with self.storage.open(f'{self.folder}/{source}', 'rb') as parquet_file:
            frame = pl.read_parquet(parquet_file)
        return frame.with_columns(pl.lit(source).alias(FILE_COLUMN)).lazy()

    def _align_types(self, frame):
        """
        Converts the columns written before a field changed type to the current
        one: dates and datetimes in the project time zone, any type to text, and
        text to number or boolean, empty where it does not convert and kept in a
        RAW_TEXT_PREFIX column. Columns that are no longer fields become text.
        """
        fields = self.model._meta.concrete_fields
        attnames = [field.attname for field in fields]
        date_fields = [
            field.attname for field in fields
            if isinstance(field, models.DateField) and not isinstance(field, models.DateTimeField)
        ]
        datetime_fields = [field.attname for field in fields if isinstance(field, models.DateTimeField)]

        # NOTE: polars does not cast the other types to text, e.g. the duration of a removed DurationField
        castable_to_text = cs.numeric() | cs.boolean() | cs.date() | cs.datetime() | cs.time() | cs.string()
        expressions = [(cs.exclude(*attnames, FILE_COLUMN) & castable_to_text).cast(pl.String)]
        if datetime_fields:
            expressions.append((cs.by_name(datetime_fields, require_all=False) & cs.date()).map_batches(
                _start_of_days, return_dtype=_datetime_type(), is_elementwise=True
            ))
        if date_fields:
            expressions.append((cs.by_name(date_fields, require_all=False) & cs.datetime()).map_batches(
                _days, return_dtype=pl.Date, is_elementwise=True
            ))
        text_fields = [field.attname for field in fields if polars_type_for_field(field) == 'String']
        not_text = castable_to_text - cs.string()
        expressions.append((cs.by_name(text_fields, require_all=False) & not_text).cast(pl.String))
        other_fields = [attname for attname in attnames if attname not in (*date_fields, *text_fields)]
        if settings.USE_TZ:
            # NOTE: polars writes a datetime column without any value in the file without time zone
            expressions.append(
                (cs.by_name(other_fields, require_all=False) & cs.datetime(time_zone=None)).dt.replace_time_zone('UTC')
            )
            # NOTE: With TIME_ZONE in DATABASES the values are read, and written, in that time zone
            expressions.append(
                (cs.by_name(other_fields, require_all=False) & cs.datetime(time_zone='*')).dt.convert_time_zone('UTC')
            )
        for dtype, names in _number_and_boolean_fields(fields).items():
            text = cs.by_name(names, require_all=False) & cs.string()
            expressions += [text.name.prefix(RAW_TEXT_PREFIX), _from_text(text, dtype)]
        return frame.with_columns(*expressions)


RANGE_LOOKUPS = ('', 'exact', 'gt', 'gte', 'lt', 'lte')


def _project_datetime(value):
    """A datetime of a lookup in UTC, or without time zone when USE_TZ is False, like the columns."""
    if settings.USE_TZ:
        # NOTE: polars does not compare datetimes of different time zones
        return (timezone.make_aware(value) if timezone.is_naive(value) else value).astimezone(dt_timezone.utc)
    return timezone.make_naive(value, timezone.get_default_timezone()) if timezone.is_aware(value) else value


def index_range(value):
    """Start (inclusive) and end (exclusive) of a value: a whole day for a date, a microsecond for a datetime."""
    if isinstance(value, datetime):
        low = _project_datetime(value)
        return low, low + timedelta(microseconds=1)
    low = index_value(value)
    if value == date.max:
        # NOTE: There is no next day, and the index has the midnight of the date
        return low, low + timedelta(microseconds=1)
    return low, index_value(value + timedelta(days=1))


def period_bounds(field, lookups):
    """
    Start (inclusive) and end (exclusive) of the period of the admin lookups on
    the date field, or None for a bound they do not restrict. Several values of
    a lookup become the period that covers all of them.
    """
    start = end = None
    for lookup, values in lookups.items():
        name, _, lookup_type = lookup.partition(LOOKUP_SEP)
        if name != field.attname or lookup_type not in RANGE_LOOKUPS:
            continue

        values = [field.to_python(value) for value in (values if isinstance(values, (list, tuple)) else [values])]
        ranges = [index_range(value) for value in values if value is not None]
        if not ranges:
            continue

        if lookup_type in ('', 'exact', 'gte', 'gt'):
            bound = min(high if lookup_type == 'gt' else low for low, high in ranges)
            start = bound if start is None else max(start, bound)
        if lookup_type in ('', 'exact', 'lt', 'lte'):
            bound = max(low if lookup_type == 'lt' else high for low, high in ranges)
            end = bound if end is None else min(end, bound)
    return start, end


@dataclass
class FileGroup:
    """Archive files whose ranges of the index field overlap."""

    files: list
    rows: int
    min_date: datetime
    max_date: datetime


def file_groups(files):
    """
    Groups of the files, which must come from the newest max_date. Groups do
    not overlap, so a page only reads the ones it shows.
    """
    groups = []
    for file in files:
        if groups and file.max_date >= groups[-1].min_date:
            group = groups[-1]
            group.files.append(file)
            group.rows += file.rows
            group.min_date = min(group.min_date, file.min_date)
        else:
            groups.append(FileGroup([file], file.rows, file.min_date, file.max_date))
    return groups


def _model_schema(model):
    return to_polars_schema({
        field.attname: polars_type_for_field(field) or 'String' for field in model._meta.concrete_fields
    })


def _datetime_type():
    return pl.Datetime('us', 'UTC') if settings.USE_TZ else pl.Datetime('us')


def _start_of_days(dates):
    """Start of each day of a series, by the time zone database of Python like the index: polars' one may differ."""
    starts = {}
    for day in dates.drop_nulls().unique().to_list():
        start = start_of_day(day)
        starts[day] = start.astimezone(dt_timezone.utc) if timezone.is_aware(start) else start
    return dates.replace_strict(starts, default=None, return_dtype=_datetime_type())


def _number_and_boolean_fields(fields):
    """Fields that are now a number or a boolean, but the primary key, by polars type."""
    type_names = {}
    for field in fields:
        type_name = polars_type_for_field(field) or ''
        is_number_or_boolean = type_name in ('Int64', 'Float64', 'Boolean') or DECIMAL_TYPE_REGEX.match(type_name)
        if is_number_or_boolean and not field.primary_key:
            type_names[field.attname] = type_name
    grouped = {}
    for attname, dtype in to_polars_schema(type_names).items():
        grouped.setdefault(dtype, []).append(attname)
    return grouped


def _from_text(text, dtype):
    if dtype == pl.Boolean:
        return text.replace_strict(BOOLEAN_TEXT, default=None, return_dtype=pl.Boolean)
    return text.cast(dtype, strict=False)


def _days(datetimes):
    """Day of each datetime of a series in the project time zone."""
    if datetimes.dtype.time_zone is None:
        if not settings.USE_TZ:
            return datetimes.dt.date()
        datetimes = datetimes.dt.replace_time_zone('UTC')
    return datetimes.dt.convert_time_zone(timezone.get_default_timezone_name()).dt.date()


def _s3_storage_options(storage):
    options = {
        'aws_access_key_id': storage.access_key,
        'aws_secret_access_key': storage.secret_key,
        'aws_session_token': storage.security_token,
        # NOTE: Not the region of the boto3 client, which falls back to us-east-1: polars does not follow the redirect
        # to the region of the bucket, but asks the bucket when it has none
        'aws_region': storage.region_name,
        'aws_endpoint_url': storage.endpoint_url,
    }
    if storage.endpoint_url and storage.endpoint_url.startswith('http://'):
        options['aws_allow_http'] = 'true'
    return {key: value for key, value in options.items() if value}


class ArchiveQuery:
    """Lazy query over the archive files, with the part of the QuerySet interface that ChangeList and Paginator use."""

    ordered = True  # The Paginator warns without it

    def __init__(self, model, folder=None, frame=None, columns=None):
        self.model = model
        self.folder = ArchiveFolder(model) if folder is None else folder
        self.frame = self.folder.load() if frame is None else frame
        self.columns = self.frame.collect_schema() if columns is None else columns
        self._count = None

    def _new(self, frame):
        return ArchiveQuery(self.model, self.folder, frame, self.columns)

    def _resolve_lookup(self, lookup):
        """Column, model field and lookup type of an admin lookup, e.g. 'customer__id__exact'."""
        parts = lookup.split(LOOKUP_SEP)
        lookup_type = 'exact'
        if len(parts) > 1 and (parts[-1] in OPERATORS or parts[-1] in TEXT_OPERATORS):
            lookup_type = parts.pop()

        field_name = parts.pop(0)
        try:
            field = self.model._meta.pk if field_name == 'pk' else self.model._meta.get_field(field_name)
        except FieldDoesNotExist:
            raise UnsupportedLookup(lookup)

        # FKs are saved by attname (customer_id), so 'customer__id' is the column itself
        is_fk = field.is_relation and getattr(field, 'concrete', False)
        if is_fk and parts:
            target = field.target_field
            if parts[0] == target.name or parts[0] == 'pk' and target.primary_key:
                parts.pop(0)

        if parts or not getattr(field, 'concrete', False) or field.attname not in self.columns:
            raise UnsupportedLookup(lookup)
        if lookup_type in TEXT_OPERATORS and self.columns[field.attname] == pl.Duration:
            # NOTE: polars does not convert a duration to text
            raise UnsupportedLookup(lookup)
        return field.attname, field, lookup_type

    def _to_column_value(self, column, field, value):
        value = _value_field(field).to_python(value)
        if value is None:
            return None

        column_type = self.columns[column]
        if column_type == pl.String:
            return str(value)
        if isinstance(value, datetime):
            return _project_datetime(value)
        if isinstance(value, (int, Decimal)):
            _sign, digits, exponent = Decimal(value).as_tuple()
            if max(len(digits), len(digits) + exponent, -exponent) > MAX_DECIMAL_DIGITS:
                # NOTE: polars panics on it instead of raising an error
                raise ValueError(f'Number with more than {MAX_DECIMAL_DIGITS} digits: {value}')
        return value

    def _condition(self, column, field, lookup_type, value):
        if lookup_type in TEXT_OPERATORS:
            function, ignore_case = TEXT_OPERATORS[lookup_type]
            expression, value = pl.col(column).cast(pl.String), str(value)
            if ignore_case:
                expression, value = expression.str.to_lowercase(), value.lower()
            return function(expression, value)
        if lookup_type == 'in':
            value = [self._to_column_value(column, field, item) for item in value]
        elif lookup_type != 'isnull':
            value = self._to_column_value(column, field, value)
        return OPERATORS[lookup_type](pl.col(column), value)

    def apply_lookups(self, params):
        """Filters by {lookup: [values]}, with OR between the values and AND between the lookups."""
        conditions = []
        for lookup, values in params.items():
            if not isinstance(values, (list, tuple)):
                values = [values]
            if not values:
                continue

            column, field, lookup_type = self._resolve_lookup(lookup)
            if lookup_type == 'in' and (isinstance(values[0], str) or not isinstance(values[0], Iterable)):
                # NOTE: The filters of Django have a list of lists here, and multi-select filters of other packages the
                # list of the values
                values = [values]
            conditions.append(reduce(operator.or_, (
                self._condition(column, field, lookup_type, value) for value in values
            )))

        if not conditions:
            return self
        return self._new(self.frame.filter(*conditions))

    def search(self, search_fields, term):
        """Same as ModelAdmin.get_search_results, but returns the query and the search fields not in the archive."""
        if not search_fields or not term:
            return self, []

        lookups, ignored = [], []
        for search_field in search_fields:
            lookup_type = SEARCH_PREFIXES.get(search_field[0], 'icontains')
            lookup = search_field[1:] if search_field[0] in SEARCH_PREFIXES else search_field
            if lookup.split(LOOKUP_SEP)[-1] not in {**OPERATORS, **TEXT_OPERATORS}:
                lookup = f'{lookup}{LOOKUP_SEP}{lookup_type}'

            try:
                lookups.append(self._resolve_lookup(lookup))
            except UnsupportedLookup:
                ignored.append(search_field)

        if not lookups:
            return self._new(self.frame.filter(pl.lit(False))), ignored

        conditions = []
        for bit in smart_split(term):
            if bit.startswith(('"', "'")) and bit[0] == bit[-1]:
                bit = unescape_string_literal(bit)
            matches = []
            for column, field, lookup_type in lookups:
                try:
                    matches.append(self._condition(column, field, lookup_type, bit))
                except (*CONVERSION_ERRORS, OverflowError):
                    # NOTE: Like in the ModelAdmin, a term that the field does not convert matches no row by it
                    continue
            conditions.append(reduce(operator.or_, matches, pl.lit(False)))
        return self._new(self.frame.filter(*conditions)), ignored

    def sort(self, ordering):
        """Sorts by the columns of the archive, ignoring expressions and relations."""
        columns, descending = [], []
        for item in ordering:
            if not isinstance(item, str):
                continue
            try:
                column, _, _ = self._resolve_lookup(item.removeprefix('-'))
            except UnsupportedLookup:
                continue

            if column not in columns:
                columns.append(column)
                descending.append(item.startswith('-'))

        if not columns:
            return self
        # Nulls like PostgreSQL: last in ascending order and first in descending order
        return self._new(self.frame.sort(columns, descending=descending, nulls_last=[not d for d in descending]))

    @staticmethod
    def _from_parquet_value(field, value):
        if value is None:
            return None
        field = _value_field(field)
        if field.get_internal_type() == 'JSONField':
            return json.loads(value, cls=field.decoder)
        return field.to_python(value)

    def _field_value(self, field, row):
        """Value of the field, and the value as it is in the file when the field no longer converts it."""
        # NOTE: None for a field outside the archive, otherwise the model would fill in the default
        value = row.get(field.attname)
        text = row.get(RAW_TEXT_PREFIX + field.attname)
        if value is None and text is not None:
            return None, text
        try:
            return self._from_parquet_value(field, value), None
        except CONVERSION_ERRORS:
            return None, value

    def _instances(self, data_frame):
        """
        Unsaved instances of the rows. A value the field no longer converts is
        kept as it is in the file, in RAW_VALUES and in the field, except in a
        relation, where it would be looked up in the related table.
        """
        fields = self.model._meta.concrete_fields
        attnames = {field.attname for field in fields}
        instances = []
        for row in data_frame.iter_rows(named=True):
            values, raw_values = {}, {}
            for field in fields:
                value, raw_value = self._field_value(field, row)
                if raw_value is not None:
                    raw_values[field.attname] = raw_value
                    value = None if field.is_relation else raw_value
                values[field.attname] = value

            instance = self.model(**values)
            setattr(instance, RAW_VALUES, raw_values)
            setattr(instance, EXTRA_COLUMNS, {
                name: value for name, value in row.items()
                if name not in attnames and name != FILE_COLUMN and not name.startswith(RAW_TEXT_PREFIX)
            })
            instances.append(instance)
        return instances

    def count(self):
        if self._count is None:
            self._count = self.frame.select(pl.len()).collect(engine='streaming').item()
        return self._count

    def __len__(self):
        return self.count()

    def __iter__(self):
        return iter(self._instances(self.frame.collect(engine='streaming')))

    def __getitem__(self, index):
        if not isinstance(index, slice):
            return self[index:index + 1][0]

        start = index.start or 0
        length = None if index.stop is None else index.stop - start
        pk = self.model._meta.pk.attname
        if pk not in self.columns:
            return self._instances(self.frame.slice(start, length).collect(engine='streaming'))

        # NOTE: Sorting with every column would load the whole period into memory, so the page is picked with only the
        # pk and the file of each row
        keys = self.frame.select(pk, FILE_COLUMN).slice(start, length).collect(engine='streaming')
        if keys.is_empty():
            return []
        sources = sort_newest_first(keys[FILE_COLUMN].unique())
        # NOTE: The page reads fewer files, whose type of the primary key may be narrower than the one of keys
        rows = (
            self.folder.read(sources)
            .with_columns(pl.col(pk).cast(keys.schema[pk]))
            .filter(pl.col(pk).is_in(keys[pk].implode()))
            .collect(engine='streaming')
        )
        return self._instances(keys.join(rows, on=[pk, FILE_COLUMN], how='left', maintain_order='left'))

    def _clone(self):
        # ChangeList calls it to show every result at once
        return list(self)


class IndexedQuery:
    """Rows sorted by the index field, read only from the groups of files (file_groups) of each page."""

    ordered = True

    def __init__(self, model, folder, files, period=(None, None), lookups=None, ordering=()):
        """The lookups must be on the index field alone, and the ordering must start with it."""
        self.model = model
        self.folder = folder
        self.period = period
        self.lookups = lookups or {}
        self.ordering = list(ordering)
        self.columns = {**(folder.schema or {}), FILE_COLUMN: pl.String}
        groups = file_groups(files)
        self.groups = groups if not ordering or ordering[0].startswith('-') else groups[::-1]
        self._counts = None

    def _query(self, group):
        # NOTE: A query per group, since the types of its files may differ from the ones of the newest file
        query = ArchiveQuery(self.model, self.folder, self.folder.load(file.path for file in group.files))
        return query.apply_lookups(self.lookups).sort(self.ordering)

    def _is_inside_period(self, group):
        start, end = self.period
        return (start is None or group.min_date >= start) and (end is None or group.max_date < end)

    def _group_counts(self):
        if self._counts is None:
            self._counts = [
                group.rows if self._is_inside_period(group) else self._query(group).count()
                for group in self.groups
            ]
        return self._counts

    def count(self):
        return sum(self._group_counts())

    def __len__(self):
        return self.count()

    def __iter__(self):
        return iter(self[0:None])

    def __getitem__(self, index):
        if not isinstance(index, slice):
            return self[index:index + 1][0]

        start = index.start or 0
        stop = self.count() if index.stop is None else index.stop
        rows, offset = [], 0
        for group, count in zip(self.groups, self._group_counts()):
            if offset >= stop:
                break
            if offset + count > start:
                rows += self._query(group)[max(start - offset, 0):min(stop, offset + count) - offset]
            offset += count
        return rows

    def _clone(self):
        return list(self)
