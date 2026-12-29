import operator
from datetime import timedelta
from functools import reduce

from dateutil.relativedelta import relativedelta

from django.conf import settings
from django.contrib.contenttypes.models import ContentType
from django.core.exceptions import FieldDoesNotExist
from django.db import connections, models, router
from django.db.models import F, Q
from django.db.models.constants import LOOKUP_SEP
from django.utils import timezone
from django.utils.translation import gettext_lazy as _

from parquet_archive.conf import ALL_FIELDS, get_column_spec
from parquet_archive.schema import (
    field_of_path, is_date_path, polars_type_for_field, reads_own_table, relations_blocking_delete, repeats_rows,
    to_polars_schema, type_of_path, widens
)

INDEXING_RETRY_AFTER = timedelta(hours=1)

BLOCKING_RELATIONS = 'its rows are deleted after archiving and these relations prevent it'

WILDCARD_IGNORED_COLUMNS = (
    'ignore_db_columns in PARQUET_ARCHIVE_COLUMNS["*"] would delete the values of those columns in every archived '
    'table without archiving them, declare it in the column spec of each model'
)

SPEC_KEYS = ('fields', 'exclude', 'filter', 'ordering', 'ignore_db_columns')


def _spec_names(field):
    return {field.name, field.attname}


def _is_names(value):
    return isinstance(value, (list, tuple)) and all(isinstance(name, str) for name in value)


def spec_format_problems(spec):
    """What in a column spec is not in its format, e.g. a string, which would be read letter by letter."""
    if not isinstance(spec, dict):
        return ['the column spec is not a dict, e.g. {"fields": "__all__", "exclude": ["notes"]}']
    problems = []
    for key, value in spec.items():
        if key not in SPEC_KEYS:
            problems.append(
                f'{key} is not a key of the column spec, which takes fields, exclude, filter, ordering and '
                'ignore_db_columns'
            )
        elif key == 'fields' and value != ALL_FIELDS and not _is_names(value):
            problems.append('fields in the column spec is neither "__all__" nor a list of names')
        elif key != 'fields' and not _is_names(value):
            problems.append(f'{key} in the column spec is not a list of names')
    return problems


def spec_columns(model, spec):
    """Columns (attnames) that a column spec selects, in the order of the model."""
    fields, exclude = spec.get('fields'), set(spec.get('exclude', []))
    return [
        field.attname for field in model._meta.concrete_fields
        if (fields == ALL_FIELDS or _spec_names(field) & set(fields or [])) and not _spec_names(field) & exclude
    ]


def spec_problems(model, spec):
    """What in a column spec does not match the model."""
    fields, exclude = spec.get('fields'), spec.get('exclude', [])
    names = set().union(*(_spec_names(field) for field in model._meta.concrete_fields))
    listed = [*(fields if fields not in (None, ALL_FIELDS) else []), *exclude]
    problems = [f'{name} in the column spec is not a field of the model' for name in listed if name not in names]
    problems += [
        f'{pk.attname} is the primary key, which the archive always saves, and cannot be excluded'
        for pk in model._meta.pk_fields
        if _spec_names(pk) & set(exclude)
    ]
    if fields not in (None, ALL_FIELDS):
        problems += [
            f'{field.attname} is neither in fields nor in exclude of the column spec'
            for field in model._meta.concrete_fields
            if not _spec_names(field) & set(listed)
        ]
        problems += [
            f'{field.attname} is both in fields and in exclude of the column spec'
            for field in model._meta.concrete_fields
            if _spec_names(field) & set(fields) and _spec_names(field) & set(exclude)
        ]
    if fields is not None:
        problems += [
            f'{column} has a type the archive does not support'
            for column in spec_columns(model, spec)
            if polars_type_for_field(model._meta.get_field(column)) is None
        ]
    if 'filter' in spec:
        if not spec['filter']:
            problems.append('the filter of the column spec has no date fields')
        problems += [
            f'{path} in the filter of the column spec is not a date field of the model'
            for path in spec['filter']
            if not is_date_path(model, path)
        ]
    problems += [
        f'{item} in the ordering of the column spec is not a field of the model'
        for item in spec.get('ordering', [])
        if item != '?' and type_of_path(model, item.removeprefix('-')) is None
    ]
    problems += [
        f'{path} in the {key} of the column spec goes through a relation with many rows, which would repeat the '
        'archived rows'
        for key in ('filter', 'ordering')
        for path in spec.get(key, [])
        if repeats_rows(model, path.removeprefix('-'))
    ]
    return problems


def table_columns(model):
    """Columns of the model's tables in the database (its own and those of its parents), as (table, column) pairs."""
    connection = connections[router.db_for_write(model)]
    tables = [model, *model._meta.get_parent_list()]
    columns = []
    with connection.cursor() as cursor:
        for table in dict.fromkeys(table_model._meta.db_table for table_model in tables):
            # NOTE: The introspection of Django does not find a table of another schema (db_table 'audit"."request')
            cursor.execute(f'SELECT * FROM {connection.ops.quote_name(table)} WHERE 1 = 0')
            columns += [(table, column[0]) for column in cursor.description]
    return columns


def orphan_columns(model, columns, ignored):
    """Columns of the table that no field maps to, whose values would be deleted without being archived."""
    known = {(field.model._meta.db_table, field.column) for field in model._meta.concrete_fields}
    return [column for table, column in columns if (table, column) not in known and column not in ignored]


def excluded_names(model, spec):
    """Names and attnames of the fields in the exclude of a column spec (e.g. customer and customer_id)."""
    exclude = set(spec.get('exclude', []))
    return exclude.union(*(_spec_names(field) for field in model._meta.concrete_fields if _spec_names(field) & exclude))


def unsaved_columns(model, schema, exclude):
    """
    Fields in neither the saved schema nor the exclude, e.g. added after the
    policy was saved or left out on purpose: the schema cannot tell them apart.
    """
    return [
        field.attname for field in model._meta.concrete_fields
        if not (_spec_names(field) | ({'pk'} if field.primary_key else set())) & {*schema, *exclude}
    ]


class ArchivePolicy(models.Model):
    """Table whose old rows are written to parquet files and then deleted."""

    class TimeUnit(models.TextChoices):
        DAYS = 'days', _('Days')
        MONTHS = 'months', _('Months')
        YEARS = 'years', _('Years')

    created_at = models.DateTimeField(_('created at'), default=timezone.now, editable=False)
    updated_at = models.DateTimeField(_('updated at'), auto_now=True)
    content_type = models.OneToOneField(
        ContentType,
        on_delete=models.PROTECT,
        related_name='+',
        verbose_name=_('model'),
        help_text=_('Model whose old rows are moved to the archive.')
    )
    active = models.BooleanField(
        _('active'),
        default=True,
        help_text=_('Only active policies are run by the archive task.')
    )
    # {'rows_per_file': 3000, 'filter': {'fields': ['requested_at'], 'keep_for': 3, 'unit': 'months'},
    #  'ordering': ['-requested_at'], 'schema': {'id': 'String', 'requested_at': 'Datetime'}}
    config = models.JSONField(
        _('configuration'),
        help_text=_('Dict consumed by the archive task: rows_per_file, filter, ordering and schema.')
    )
    run_started_at = models.DateTimeField(
        _('run started at'),
        null=True,
        blank=True,
        editable=False,
        help_text=_('Start of the last run of the archive task for this table.')
    )
    run_finished_at = models.DateTimeField(
        _('run finished at'),
        null=True,
        blank=True,
        editable=False,
        help_text=_(
            'End of the last run that finished without error. Older than the start when the last run failed or '
            'is still going.'
        )
    )
    indexed_at = models.DateTimeField(
        _('files indexed at'),
        null=True,
        blank=True,
        editable=False,
        help_text=_('Last run of the indexing of the archive files, which the admin needs to list all of them.')
    )
    indexing_requested_at = models.DateTimeField(
        _('indexing requested at'),
        null=True,
        blank=True,
        editable=False,
        help_text=_('When the admin last queued the indexing of the archive files by itself.')
    )

    class Meta:
        verbose_name = _('archive policy')
        verbose_name_plural = _('archive policies')

    def __str__(self):
        return f'{self.content_type.app_label}.{self.content_type.model}'

    def get_filter(self):
        """Rows where any of the date fields is before the cutoff, calculated at each run."""
        row_filter, fields = self.config['filter'], self.get_filter_fields()
        if not fields:
            # NOTE: An empty Q() would select (and delete) the whole table
            raise ValueError(f'Archive policy {self} has no date fields in the filter.')

        cutoff = timezone.now() - relativedelta(**{row_filter['unit']: row_filter['keep_for']})
        return reduce(operator.or_, (Q(**{f'{field}__lte': cutoff}) for field in fields))

    def get_filter_fields(self):
        return get_column_spec(self.content_type).get('filter', self.config['filter']['fields'])

    def get_dropped_fields(self):
        """
        Saved columns that are no longer fields of the model, which the policy
        skips. While the table still has them, model_problems stops it.
        """
        model = self.content_type.model_class()
        if model is None or 'fields' in get_column_spec(self.content_type):
            return []
        return [
            name for name in self.config['schema'] if LOOKUP_SEP not in name and field_of_path(model, name) is None
        ]

    def get_ordering(self):
        return get_column_spec(self.content_type).get('ordering', self.config['ordering'])

    def claim_indexing(self):
        """Marks the indexing as requested and returns True, or False when a request is still pending."""
        now = timezone.now()
        claimable = (
            Q(indexing_requested_at__isnull=True)
            | Q(indexing_requested_at__lt=now - INDEXING_RETRY_AFTER)
            | Q(indexed_at__gte=F('indexing_requested_at'))
        )
        claimed = ArchivePolicy.objects.filter(claimable, pk=self.pk).update(indexing_requested_at=now)
        return bool(claimed)

    @classmethod
    def get_with_index_field(cls, model):
        """Policy of the model and its index field, or None for each of them."""
        policy = cls.objects.filter(content_type=ContentType.objects.get_for_model(model)).first()
        return policy, policy.get_index_field() if policy else None

    def get_index_field(self):
        """
        Date field that the files are sorted by, so that each one covers a short
        stretch of it and the admin reads only the files of each page.
        """
        ordering = self.get_ordering()
        if not ordering:
            return None

        name = ordering[0].removeprefix('-')
        try:
            field = self.content_type.model_class()._meta.get_field(name)
        except FieldDoesNotExist:
            return None
        if not isinstance(field, models.DateField) or field.null or field.attname not in self.get_schema_fields():
            return None
        return field.attname

    def model_problems(self):
        """What stops the archive of the table until the code or the policy changes."""
        model = self.content_type.model_class()
        if model is None:
            return ['its model is no longer in the project']

        spec = get_column_spec(self.content_type)
        # NOTE: The system checks also report the spec, but call_command and --skip-checks skip them
        problems = spec_format_problems(spec)
        if problems:
            return problems
        problems = spec_problems(model, spec)
        # The spec is the object of '*' when the model has none of its own
        if spec.get('ignore_db_columns') and spec is settings.PARQUET_ARCHIVE_COLUMNS.get('*'):
            problems.append(WILDCARD_IGNORED_COLUMNS)
        if 'fields' in spec:
            columns = [column for column in spec_columns(model, spec) if column in self.config['schema']]
        else:
            exclude = excluded_names(model, spec)
            problems += [
                f'{column} is not in the saved columns, archive or exclude it in PARQUET_ARCHIVE_COLUMNS["{self}"]'
                for column in unsaved_columns(model, self.config['schema'], exclude)
            ]
            columns = [column for column in self.config['schema'] if column not in exclude]
        orphans = orphan_columns(model, table_columns(model), spec.get('ignore_db_columns', []))
        if orphans:
            problems.append(
                f'its table has columns that are not in the model ({", ".join(orphans)}), whose values would be '
                'deleted without being archived'
            )
        dropped = self.get_dropped_fields()
        # NOTE: PostgreSQL returns the values as the column holds them, and the write guard finds the ones that the type
        # would cut. The converters of SQLite and Oracle cut them before, when reading
        narrowing_stops = connections[router.db_for_read(model)].vendor != 'postgresql'
        # A policy created by a migration may have anything values() takes, e.g. pk, customer or customer__name
        for column in columns:
            if column in dropped:
                continue
            field = field_of_path(model, column)
            if field is None:
                # NOTE: A renamed field also looks removed, and archiving without its column would lose its data
                problems.append(f'the saved column {column} is no longer in the model')
                continue
            saved_type, current_type = self.config['schema'][column], polars_type_for_field(field)
            if current_type is None:
                problems.append(f'{column} has a type the archive does not support')
            elif narrowing_stops and not widens(saved_type, current_type):
                problems.append(
                    f'{column} is saved as {saved_type} but the field is now {current_type}, which could cut the values'
                )

        paths = dict.fromkeys([
            *self.get_filter_fields(),
            *(item.removeprefix('-') for item in self.get_ordering() if item != '?'),
        ])
        problems += [f'{path} is no longer in the model' for path in paths if field_of_path(model, path) is None]
        problems += [
            f'{path} goes through a relation with many rows, which would repeat the archived rows'
            for path in paths if repeats_rows(model, path)
        ]
        if 'filter' not in spec:
            problems += [
                f'{path} in the filter is not a date field'
                for path in self.get_filter_fields()
                if type_of_path(model, path) is not None and not is_date_path(model, path)
                and not isinstance(field_of_path(model, path), models.JSONField)
            ]
        unit = self.config['filter']['unit']
        if not unit.endswith('s'):
            # NOTE: relativedelta also takes the singular, which replaces that part of the date instead of subtracting
            # it: with day=90 the cutoff is the end of the month, after every row
            problems.append(f'{unit} is not a unit of the age (days, months or years)')
        relations = relations_blocking_delete(model)
        if relations:
            problems.append(f'{BLOCKING_RELATIONS}: {", ".join(relations)}')
        # The column spec and the saved columns report the same unsupported field
        return list(dict.fromkeys(problems))

    def get_schema_fields(self):
        """Archived columns in the order of the model, since jsonb does not keep the order of the saved ones."""
        schema = self.config['schema']
        model = self.content_type.model_class()
        if model is None:
            return list(schema)
        spec = get_column_spec(self.content_type)
        if 'fields' in spec:
            return spec_columns(model, spec)
        skipped = {*excluded_names(model, spec), *self.get_dropped_fields()}
        schema = [column for column in schema if column not in skipped]
        model_fields = [field.attname for field in model._meta.concrete_fields]
        outside_model = [field for field in schema if field not in model_fields]
        return [field for field in model_fields if field in schema] + outside_model

    def get_column_types(self):
        """Type name of each archived column from its current field, or the saved one when it has none."""
        model = self.content_type.model_class()
        schema = self.config['schema']
        types = {}
        for column in self.get_schema_fields():
            field = field_of_path(model, column) if model else None
            current_type = polars_type_for_field(field) if field else None
            types[column] = current_type or schema.get(column)
        return types

    def get_archive_info(self):
        types = self.get_column_types()
        model, rows_filter = self.content_type.model_class(), self.get_filter()
        # NOTE: The delete of the previous files sets a foreign key to the table itself to null, which takes the row out
        # of a filter that follows it, and the key would be in no file
        reads_itself = any(reads_own_table(model, path) for path in self.get_filter_fields())
        return {
            'rows_per_file': self.config['rows_per_file'],
            'content_type': self.content_type,
            'index_field': self.get_index_field(),
            'model': model,
            'filter': rows_filter,
            'recheck_filter': Q() if reads_itself else rows_filter,
            'ordering': self.get_ordering(),
            'schema': to_polars_schema(types),
            'json_columns': [column for column, type_name in types.items() if type_name == 'Json'],
        }


class ArchiveFile(models.Model):
    """Parquet file of the archive, with its rows and the range of the policy's index field."""

    content_type = models.ForeignKey(ContentType, on_delete=models.CASCADE, related_name='+', verbose_name=_('model'))
    path = models.CharField(_('path'), max_length=255, help_text=_('Path inside the model folder.'))
    rows = models.PositiveIntegerField(_('rows'))
    field = models.CharField(
        _('index field'),
        max_length=100,
        blank=True,
        help_text=_('Field of the first and last dates, empty when the policy has no index field.')
    )
    min_date = models.DateTimeField(_('first date'), null=True, blank=True)
    max_date = models.DateTimeField(_('last date'), null=True, blank=True)

    class Meta:
        verbose_name = _('archive file')
        verbose_name_plural = _('archive files')
        constraints = [
            models.UniqueConstraint(fields=('content_type', 'path'), name='parquet_archive_unique_file_path'),
        ]
        indexes = [
            models.Index(fields=('content_type', 'field', 'max_date'), name='parquet_archive_file_max_date'),
        ]

    def __str__(self):
        return self.path
