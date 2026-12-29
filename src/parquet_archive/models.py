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

from parquet_archive.checks import WILDCARD_IGNORED_COLUMNS
from parquet_archive.conf import ALL_FIELDS, get_column_spec
from parquet_archive.schema import (
    field_of_path, is_date_path, polars_type_for_field, relations_blocking_delete, repeats_rows, to_polars_schema,
    type_of_path, widens
)

INDEXING_RETRY_AFTER = timedelta(hours=1)

BLOCKING_RELATIONS = 'its rows are deleted after archiving and these relations prevent it'

SPEC_KEYS = ('fields', 'exclude', 'filter', 'ordering', 'ignore_db_columns')


def _spec_names(field):
    return {field.name, field.attname}


def _is_names(value):
    return isinstance(value, (list, tuple)) and all(isinstance(name, str) for name in value)


def spec_format_problems(spec):
    """
    What in a column spec is not in its format (see get_column_spec): not a
    dict, a key it does not take, or a value that is not a list of names
    (fields also takes '__all__'). A string would be read letter by letter.
    """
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
    """
    What in a column spec does not match the model: names that are not
    fields, the primary key in exclude, fields neither in fields nor in
    exclude (when fields is a list), selected fields whose type the archive
    does not support, and paths of the filter or of the ordering that are not
    fields. Without fields, the policy archives its saved columns less the
    excluded ones.
    """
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
    tables = dict.fromkeys([model, *model._meta.get_parent_list()])
    columns = []
    with connection.cursor() as cursor:
        for table in dict.fromkeys(table_model._meta.db_table for table_model in tables):
            # NOTE: Not the introspection of Django, which does not find a table of another schema (e.g. a db_table
            # like 'audit"."request')
            cursor.execute(f'SELECT * FROM {connection.ops.quote_name(table)} WHERE 1 = 0')
            columns += [(table, column[0]) for column in cursor.description]
    return columns


def orphan_columns(model, columns, ignored):
    """
    Columns of table_columns that no field of the model maps to, e.g. the code
    is older than the migrations applied or a field was removed only from the
    model. Their values would be deleted with the rows without being archived.
    """
    known = {(field.model._meta.db_table, field.column) for field in model._meta.concrete_fields}
    return [column for table, column in columns if (table, column) not in known and column not in ignored]


def excluded_names(model, spec):
    """Names and attnames of the fields in the exclude of a column spec (e.g. customer and customer_id)."""
    exclude = set(spec.get('exclude', []))
    return exclude.union(*(_spec_names(field) for field in model._meta.concrete_fields if _spec_names(field) & exclude))


def unsaved_columns(model, schema, exclude):
    """
    Fields of the model that neither the saved schema nor the exclude of the
    column spec name, e.g. added after the policy was saved, left out on
    purpose or of a type the archive does not support. The saved schema
    cannot tell them apart, and their values would be deleted without being
    archived.
    """
    return [
        field.attname for field in model._meta.concrete_fields
        if not (_spec_names(field) | ({'pk'} if field.primary_key else set())) & {*schema, *exclude}
    ]


class ArchivePolicy(models.Model):
    """
    Table that is archived (parquet_archive.archive.archive_tables).

    Rows older than the configured age are written to apache parquet files in
    the archive storage and then deleted from the table. The config is the
    dict consumed by the task, in a serializable format:
    {
        'rows_per_file': 3000,
        'filter': {'fields': ['requested_at'], 'keep_for': 3, 'unit': 'months'},
        'ordering': ['-requested_at'],
        'schema': {'id': 'String', 'requested_at': 'Datetime', 'amount': 'Decimal(14,2)'}
    }
    """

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
        """
        Rows where any of the date fields is before the cutoff. The cutoff is
        calculated when the archive runs.
        """
        row_filter, fields = self.config['filter'], self.get_filter_fields()
        if not fields:
            raise ValueError(f'Archive policy {self} has no date fields in the filter.')

        cutoff = timezone.now() - relativedelta(**{row_filter['unit']: row_filter['keep_for']})
        return reduce(operator.or_, (Q(**{f'{field}__lte': cutoff}) for field in fields))

    def get_filter_fields(self):
        """Date fields of the filter: the ones of the column spec in the code, when it has them, or the saved ones."""
        spec = get_column_spec(self.content_type) or {}
        return spec.get('filter', self.config['filter']['fields'])

    def get_dropped_fields(self):
        """
        Saved columns that are no longer fields of the model, by name (never a
        path of a relation), e.g. after a RemoveField: the policy skips them,
        and model_problems stops it while the table still has their column. A
        column spec with fields replaces the saved columns.
        """
        model = self.content_type.model_class()
        spec = get_column_spec(self.content_type) or {}
        if model is None or 'fields' in spec:
            return []
        return [
            name for name in self.config['schema'] if LOOKUP_SEP not in name and field_of_path(model, name) is None
        ]

    def get_ordering(self):
        """Ordering of the files: the one of the column spec in the code, when it has one, or the saved one."""
        spec = get_column_spec(self.content_type) or {}
        return spec.get('ordering', self.config['ordering'])

    def claim_indexing(self):
        """
        Marks the indexing of the archive files as requested, unless a request
        is still pending (newer than INDEXING_RETRY_AFTER and not finished
        yet). Returns whether it marked, so concurrent requests queue the
        indexing only once.
        """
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
        Field whose range the admin uses to pick the files of each page: the
        first of the ordering, when it is a date field of the model itself,
        not null and saved in the archive. The files are written sorted by it,
        so each one covers a short stretch of it.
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
        """
        What in the policy no longer matches its model, so its table is not
        archived until the code or the policy changes: the model removed from
        the project, a saved column of a relation path removed, a column of
        the table that no field maps to (see orphan_columns), a field outside
        the saved columns (without a column spec in the code), a field whose
        type the archive does not support, a field whose current type does not
        widen the saved one (see widens; not on PostgreSQL), a field of the
        filter or of the ordering removed, or a relation that the delete of
        the archived rows would cascade to or be blocked by (see
        relations_blocking_delete). Empty when the policy can run. A field
        whose type changed is archived with its current type (see
        get_column_types).
        """
        model = self.content_type.model_class()
        if model is None:
            return ['its model is no longer in the project']

        spec = get_column_spec(self.content_type) or {}
        # NOTE: E005 stops it in the checks, which call_command('migrate') and --skip-checks skip, and the rest reads
        # the spec as a dict of lists
        problems = spec_format_problems(spec)
        if problems:
            return problems
        problems = spec_problems(model, spec) if spec else []
        # NOTE: E004 also stops it only in the checks. The spec is the object of '*' when the model has none of its own
        if spec.get('ignore_db_columns') and spec is settings.PARQUET_ARCHIVE_COLUMNS.get('*'):
            problems.append(WILDCARD_IGNORED_COLUMNS)
        if 'fields' in spec:
            columns = {
                column: self.config['schema'][column]
                for column in spec_columns(model, spec)
                if column in self.config['schema']
            }
        else:
            exclude = excluded_names(model, spec)
            problems += [
                f'{column} is not in the saved columns, archive or exclude it in PARQUET_ARCHIVE_COLUMNS["{self}"]'
                for column in unsaved_columns(model, self.config['schema'], exclude)
            ]
            columns = {
                column: type_name for column, type_name in self.config['schema'].items() if column not in exclude
            }
        orphans = orphan_columns(model, table_columns(model), spec.get('ignore_db_columns', []))
        if orphans:
            problems.append(
                f'its table has columns that are not in the model ({", ".join(orphans)}), whose values would be '
                'deleted without being archived'
            )
        dropped = self.get_dropped_fields()
        # NOTE: PostgreSQL returns the decimals and dates as the column holds them, so the write guard sees any value
        # that the current type would cut; the converters of SQLite and Oracle cut them when reading, before the guard
        narrowing_stops = connections[router.db_for_read(model)].vendor != 'postgresql'
        # NOTE: A column of a policy created by a migration may be anything values() takes, e.g. the name of a
        # foreign key, pk or a field of a relation
        for column, saved_type in columns.items():
            if column in dropped:
                continue
            field = field_of_path(model, column)
            if field is None:
                # NOTE: A renamed field also looks removed, and archiving without its column would lose its data
                problems.append(f'the saved column {column} is no longer in the model')
                continue
            current_type = polars_type_for_field(field)
            if current_type is None:
                # NOTE: Fields with from_db_value (e.g. encrypted) would be archived as the decrypted object
                problems.append(f'{column} has a type the archive does not support')
            elif narrowing_stops and not widens(saved_type, current_type):
                problems.append(
                    f'{column} is saved as {saved_type} but the field is now {current_type}, which could cut the values'
                )

        # NOTE: dict.fromkeys drops the paths both in the filter and in the ordering, and ? is a random ordering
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
        # NOTE: The column spec and the saved columns report the same unsupported field
        return list(dict.fromkeys(problems))

    def get_schema_fields(self):
        """
        Schema fields in the order they are declared in the model. Postgres
        jsonb does not keep the key order, and this order defines the columns
        of the parquet files.
        """
        schema = self.config['schema']
        model = self.content_type.model_class()
        if model is None:
            return list(schema)
        spec = get_column_spec(self.content_type) or {}
        if 'fields' in spec:
            return spec_columns(model, spec)
        skipped = {*excluded_names(model, spec), *self.get_dropped_fields()}
        schema = [column for column in schema if column not in skipped]
        model_fields = [field.attname for field in model._meta.concrete_fields]
        outside_model = [field for field in schema if field not in model_fields]
        return [field for field in model_fields if field in schema] + outside_model

    def get_column_types(self):
        """
        Polars type name of each saved column, in the order of
        get_schema_fields, from its current field: the types in the schema are
        the ones of the last save, and a field whose type widened since then
        is archived with the new one. A column without a current type (its
        field removed or not supported) keeps the saved one, and
        model_problems stops the archive of the policy, as it does when the
        type narrowed.
        """
        model = self.content_type.model_class()
        schema = self.config['schema']
        types = {}
        for column in self.get_schema_fields():
            field = field_of_path(model, column) if model else None
            current_type = polars_type_for_field(field) if field else None
            types[column] = current_type or schema.get(column)
        return types

    def get_archive_info(self):
        """Builds the dict in the format consumed by archive_tables."""
        types = self.get_column_types()
        return {
            'rows_per_file': self.config['rows_per_file'],
            'content_type': self.content_type,
            'index_field': self.get_index_field(),
            'model': self.content_type.model_class(),
            'filter': self.get_filter(),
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
