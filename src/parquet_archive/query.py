import json
import operator
import posixpath
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone as dt_timezone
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
except ImportError:  # NOTE: django-storages is optional (the "s3" extra)
    S3Boto3Storage, S3_ERRORS = None, ()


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

# NOTE: (function, ignore_case) pairs: the "i" lookups compare the column and the value in lowercase
TEXT_OPERATORS = {
    'iexact': (operator.eq, True),
    'contains': (_contains, False),
    'icontains': (_contains, True),
    'startswith': (_startswith, False),
    'istartswith': (_startswith, True),
    'endswith': (_endswith, False),
    'iendswith': (_endswith, True),
}

# NOTE: Same search_fields prefixes as ModelAdmin.get_search_results ('@' becomes icontains)
SEARCH_PREFIXES = {'^': 'istartswith', '=': 'iexact', '@': 'icontains'}

# NOTE: Source file of each row, so pagination rereads only the files of the page
FILE_COLUMN = '_parquet_archive_file'

# NOTE: A missing or unreadable file fails with OSError in the Django storage and with a polars error on S3, where
# listing the folder fails with a boto3 error
READ_ERRORS = (OSError, pl.exceptions.PolarsError, *S3_ERRORS)

# NOTE: Errors of a model field converting a value written before the field changed type
CONVERSION_ERRORS = (ValidationError, ValueError, TypeError)

# NOTE: Attributes of the instances read from the archive (see ArchiveQuery._instances)
RAW_VALUES = '_parquet_archive_raw_values'
EXTRA_COLUMNS = '_parquet_archive_extra_columns'

# NOTE: Columns with the text of fields that are now a number or a boolean (see ArchiveFolder._align_types)
RAW_TEXT_PREFIX = '_parquet_archive_text:'

# NOTE: Text that BooleanField.to_python accepts, and the text polars writes for a boolean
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
        # NOTE: Columns of every read: files without some of them get them empty, instead of following the first file
        self.schema = schema

    def paths(self):
        """Parquet files of the folder and of its subfolders, from newest to oldest."""
        # NOTE: On S3 the folder does not really exist (exists is always false) and listdir of an empty prefix does
        # not fail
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

    def load(self):
        """LazyFrame with every file of the folder."""
        return self.read(self.sources(self.paths()))

    def read_schema(self, path):
        """Columns of one file, read from its footer."""
        source = self.sources([path])[0]
        if self.is_s3:
            return pl.scan_parquet(source, storage_options=_s3_storage_options(self.storage)).collect_schema()
        with self.storage.open(f'{self.folder}/{source}', 'rb') as parquet_file:
            return pl.read_parquet_schema(parquet_file)

    def read(self, sources):
        """
        LazyFrame of the files, with the source of each row in FILE_COLUMN.
        Each file is read with its own column types, joined into a type that
        fits all of them (e.g. the decimal with more digits, or text), so the
        files written before a field changed type are still read. With a
        schema the frame has exactly its columns, empty in the files without
        them. On S3 polars reads straight from the bucket (the source is the
        URL), only the parts the query needs. Other storages (e.g. in tests)
        open the files through the Django storage.
        """
        if not sources:
            return self._align_types(
                pl.LazyFrame(schema={**(self.schema or _model_schema(self.model)), FILE_COLUMN: pl.String})
            )

        frames = [self._align_types(self._read_file(source)) for source in sources]
        if self.schema is None:
            return pl.concat(frames, how='diagonal_relaxed')
        schema = {**self.schema, FILE_COLUMN: pl.String}
        # NOTE: The empty frame makes every column of the schema exist, without forcing its types on the files. It is
        # aligned too: in a file where a datetime column has no value polars writes it without time zone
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
        Aligns the columns of a file to the current fields of the model, so
        the files written before a field changed type join the newer ones in
        the type of the field:
        - a date column of a field that is now a DateTimeField becomes the
          start of its day, and a datetime column of a field that is now a
          DateField becomes its day, both in the project time zone;
        - text in a field that is now a number or a boolean becomes that type,
          empty where it does not convert, and is kept in a RAW_TEXT_PREFIX
          column (see ArchiveQuery._instances);
        - a datetime column without time zone holds UTC, like in the index
          (see archive._stats_value): polars writes a datetime column without
          any value in the file without time zone;
        - columns that are no longer fields of the model become text (when
          polars converts their type), only shown in the detail.
        """
        fields = self.model._meta.concrete_fields
        attnames = [field.attname for field in fields]
        date_fields = [
            field.attname for field in fields
            if isinstance(field, models.DateField) and not isinstance(field, models.DateTimeField)
        ]
        datetime_fields = [field.attname for field in fields if isinstance(field, models.DateTimeField)]

        # NOTE: Only the types polars casts to text: a removed DurationField (or a list, binary...) keeps its type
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
        other_fields = [attname for attname in attnames if attname not in date_fields]
        if settings.USE_TZ:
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
    """
    Start (inclusive) and end (exclusive) of a date or datetime value, as
    saved in ArchiveFile: a whole day for a date, a microsecond for a datetime.
    """
    if isinstance(value, datetime):
        low = _project_datetime(value)
        return low, low + timedelta(microseconds=1)
    return index_value(value), index_value(value + timedelta(days=1))


def period_bounds(field, lookups):
    """
    Start (inclusive) and end (exclusive) of the period that the admin
    lookups on the date field let through, as saved in ArchiveFile (see
    index_value), or None for a bound they do not restrict. Several values of
    a lookup become the period that covers all of them, and several lookups
    the period inside all of them.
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
    Groups of the files (ArchiveFile rows, from the newest max_date), from
    newest to oldest. Groups do not overlap, so the order of the rows follows
    the order of the groups and a page only reads the groups it shows.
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
    """
    Start of each day of a Date series with schema.start_of_day, the same as
    the index: Python's time zone database, which may differ from polars' one.
    """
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
    """Day of each datetime of a series in the project time zone, the same as schema.day_of."""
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
        # NOTE: The configured region and not the one of the boto3 client, which falls back to us-east-1: boto3
        # follows the redirect to the bucket region and polars does not, but without a region polars asks the bucket
        'aws_region': storage.region_name,
        'aws_endpoint_url': storage.endpoint_url,
    }
    if storage.endpoint_url and storage.endpoint_url.startswith('http://'):
        options['aws_allow_http'] = 'true'
    return {key: value for key, value in options.items() if value}


class ArchiveQuery:
    """
    Lazy (polars) query over the archive parquet files of a model.

    Translates the admin lookups, search and ordering into polars expressions
    and implements the minimal QuerySet interface used by ChangeList and
    Paginator: count(), slicing and iteration returning (unsaved) model
    instances. Without a frame, it reads every file of the model folder.
    """

    # NOTE: Avoids the Paginator warning about unordered pagination
    ordered = True

    def __init__(self, model, folder=None, frame=None, columns=None):
        self.model = model
        self.folder = ArchiveFolder(model) if folder is None else folder
        self.frame = self.folder.load() if frame is None else frame
        self.columns = self.frame.collect_schema() if columns is None else columns
        self._count = None

    def _new(self, frame):
        return ArchiveQuery(self.model, self.folder, frame, self.columns)

    def _resolve_lookup(self, lookup):
        """
        Resolves an admin lookup (e.g. 'customer__id__exact') to the parquet
        column, the model field and the lookup type.
        """
        parts = lookup.split(LOOKUP_SEP)
        lookup_type = 'exact'
        if len(parts) > 1 and (parts[-1] in OPERATORS or parts[-1] in TEXT_OPERATORS):
            lookup_type = parts.pop()

        field_name = parts.pop(0)
        try:
            field = self.model._meta.pk if field_name == 'pk' else self.model._meta.get_field(field_name)
        except FieldDoesNotExist:
            raise UnsupportedLookup(lookup)

        # NOTE: FKs are saved by attname (e.g. customer_id), so 'customer__id' is the column itself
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
        value = field.to_python(value)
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
        if lookup_type == 'isnull':
            return OPERATORS[lookup_type](pl.col(column), value)
        if lookup_type == 'in':
            value = [self._to_column_value(column, field, item) for item in value]
        else:
            value = self._to_column_value(column, field, value)
        return OPERATORS[lookup_type](pl.col(column), value)

    def apply_lookups(self, params):
        """
        Applies lookups in the admin format: {lookup: [values]}. Values of the
        same lookup are combined with OR and the lookups with each other with AND.
        """
        conditions = []
        for lookup, values in params.items():
            if not isinstance(values, (list, tuple)):
                values = [values]
            if not values:
                continue

            column, field, lookup_type = self._resolve_lookup(lookup)
            if lookup_type == 'in' and not isinstance(values[0], (list, tuple)):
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
        """
        Search in the same format as ModelAdmin.get_search_results. Returns the
        query and the search fields ignored because they are not in the archive.
        """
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
        """Sorts by the fields that exist in the archive, ignoring expressions and relations."""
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
        # NOTE: Same as postgres: nulls last in ascending order and first in descending order
        return self._new(self.frame.sort(columns, descending=descending, nulls_last=[not d for d in descending]))

    @staticmethod
    def _from_parquet_value(field, value):
        if value is None:
            return None
        if field.get_internal_type() == 'JSONField':
            return json.loads(value, cls=field.decoder)
        return field.to_python(value)

    def _field_value(self, field, row):
        """Value of the field in the row, and the value as it is in the file when the field no longer converts it."""
        # NOTE: Fields outside the archive stay None, otherwise the model would fill in the default
        value = row.get(field.attname)
        text = row.get(RAW_TEXT_PREFIX + field.attname)
        if value is None and text is not None:
            # NOTE: Text that did not convert to the current type of the field (see ArchiveFolder._align_types)
            return None, text
        try:
            return self._from_parquet_value(field, value), None
        except CONVERSION_ERRORS:
            return None, value

    def _instances(self, data_frame):
        """
        Unsaved model instances of the rows. A value the model field no
        longer converts (written before the field changed type) is kept as it
        is in the file, in RAW_VALUES and in the field itself, except for
        relations (it would be looked up in the related table). Columns that
        are not fields of the model are in EXTRA_COLUMNS.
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
        if pk not in self.columns or FILE_COLUMN not in self.columns:
            return self._instances(self.frame.slice(start, length).collect(engine='streaming'))

        # NOTE: Sorting with every column would load the whole period into memory, so the page is picked
        # with only the pk and the file of each row, and the full rows come only from the page's files
        keys = self.frame.select(pk, FILE_COLUMN).slice(start, length).collect(engine='streaming')
        if keys.is_empty():
            return []
        sources = sort_newest_first(keys[FILE_COLUMN].unique())
        # NOTE: The page reads fewer files, so the type of the primary key may be narrower than in the first step
        rows = (
            self.folder.read(sources)
            .with_columns(pl.col(pk).cast(keys.schema[pk]))
            .filter(pl.col(pk).is_in(keys[pk].implode()))
            .collect(engine='streaming')
        )
        return self._instances(keys.join(rows, on=[pk, FILE_COLUMN], how='left', maintain_order='left'))

    def _clone(self):
        # NOTE: ChangeList uses _clone() to show every result at once
        return list(self)


class IndexedQuery:
    """Archive rows sorted by the index field, read only from the groups of files (file_groups) of each page."""

    ordered = True

    def __init__(self, model, folder, files, period=(None, None), lookups=None, ordering=()):
        """
        Counts the groups inside the period by the rows saved in the index
        and reads only those on its edges. The lookups must be on the index
        field alone and the ordering must start with it. Implements the same
        minimal QuerySet interface as ArchiveQuery.
        """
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
        sources = sort_newest_first(self.folder.sources(file.path for file in group.files))
        # NOTE: The lookups take the types of the files of the group, which may differ from the newest file's
        query = ArchiveQuery(self.model, self.folder, self.folder.read(sources))
        return query.apply_lookups(self.lookups).sort(self.ordering)

    def _is_inside_the_period(self, group):
        start, end = self.period
        return (start is None or group.min_date >= start) and (end is None or group.max_date < end)

    def _group_counts(self):
        if self._counts is None:
            self._counts = [
                group.rows if self._is_inside_the_period(group) else self._query(group).count()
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
        # NOTE: ChangeList uses _clone() to show every result at once
        return list(self)
