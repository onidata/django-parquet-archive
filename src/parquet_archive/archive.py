import logging
import math
import tempfile
import traceback
from datetime import date, datetime, time, timedelta, timezone as dt_timezone
from decimal import Decimal
from functools import partial
from uuid import UUID

import polars as pl
from celery.exceptions import SoftTimeLimitExceeded
from polars.exceptions import PolarsError

from django.conf import settings
from django.core.files import File
from django.db import connections, models, router, transaction
from django.db.models import Func, IntegerField, TextField, Value
from django.db.models.functions import Cast, Coalesce
from django.utils import timezone

from parquet_archive.checks import problem_hint
from parquet_archive.conf import get_storage
from parquet_archive.models import ArchiveFile, ArchivePolicy
from parquet_archive.query import FILE_COLUMN, READ_ERRORS, ArchiveFolder
from parquet_archive.schema import compact_type, field_of_path, index_value, model_folder, new_parquet_path

logger = logging.getLogger(__name__)

INDEX_BATCH_SIZE = 100

READ_BATCH_SIZE = 512

PROGRESS_LOG_INTERVAL = timedelta(minutes=5)

# NOTE: Bytes of long text (TextField and JSONField) in the rows of a file: past it the file is closed before
# rows_per_file, since writing the file takes a few times the size of its texts
FILE_TEXT_LIMIT = 64 * 1024 * 1024

TEXT_BYTES = 'archive_text_bytes'

TEXT_PREFIX = 'parquet_archive_text_'

UNCHANGED_TYPES = (pl.String, pl.Boolean, pl.Int64)

# NOTE: Without PanicException (it derives from BaseException): polars turns a signal received while it converts the
# values into a panic, so catching it would also catch SoftTimeLimitExceeded and KeyboardInterrupt
POLARS_ERRORS = (TypeError, PolarsError)

DIVERGENCE_CAUSE = (
    'The database columns may not match the model (e.g. a migration not applied or reverted, or a column changed by '
    'hand).'
)


class ArchiveError(Exception):
    """Archive policies that failed, each one logged with its error."""


def _policies(model_names=None):
    """Policies limited by the lowercase model name (ContentType.model), e.g. ['apirequest']."""
    policies = ArchivePolicy.objects.select_related('content_type')
    if model_names:
        policies = policies.filter(content_type__model__in=model_names)
    return policies


def _for_each_policy(policies, run, failure):
    """
    Runs each policy, logging and skipping the ones that fail, so one policy
    does not stop the others, and raises ArchiveError with them at the end.
    """
    errors = {}
    for policy in policies:
        try:
            run(policy)
        except SoftTimeLimitExceeded:
            # NOTE: The task must stop now: going on with the next tables, the hard time limit could kill the worker
            # between writing a file and deleting its rows
            raise
        # NOTE: Any error of a policy (model changed, storage, database...) is logged with its traceback
        except Exception as error:
            logger.exception(failure, policy)
            # NOTE: The error is kept until the end of the run, and its frames would keep the rows of the policy in
            # memory (e.g. the batch of a file that could not be written)
            traceback.clear_frames(error.__traceback__)
            errors[str(policy)] = error
            # NOTE: A connection dropped by the server would fail every next policy
            for connection in connections.all(initialized_only=True):
                if not connection.in_atomic_block:
                    connection.close_if_unusable_or_obsolete()
    if errors:
        raise ArchiveError(f'Archive policies that failed: {", ".join(errors)}.') from next(iter(errors.values()))


def get_archive_infos(model_names=None):
    """
    Active policies in the format consumed by the archive. model_names limits
    them by the lowercase model name (ContentType.model), e.g. ['apirequest'].
    """
    return [policy.get_archive_info() for policy in _policies(model_names).filter(active=True)]


def _instant(value):
    """A date as its midnight and a datetime with time zone in UTC, without it (see ArchiveQuery)."""
    if type(value) is date:
        return datetime.combine(value, time.min)
    if isinstance(value, datetime) and timezone.is_aware(value):
        return value.astimezone(dt_timezone.utc).replace(tzinfo=None)
    return value


def _number(value):
    # NOTE: A float is compared by its shortest repr, the one it is read back with (0.1 is the decimal 0.1)
    return Decimal(repr(value)) if isinstance(value, float) else value


def _is_nan(value):
    return isinstance(value, float) and math.isnan(value) or isinstance(value, Decimal) and value.is_nan()


def _same_value(value, written):
    """Whether polars kept the value, comparing numbers by value (1.10 is 1.1) and datetimes by instant."""
    if isinstance(value, datetime) or isinstance(written, datetime):
        return _instant(value) == _instant(written)
    if _is_nan(value) or _is_nan(written):
        return _is_nan(value) and _is_nan(written)
    return _number(value) == _number(written)


def _changed_columns(data_frame, columns):
    """
    Columns whose values polars changed when building the file, e.g. a decimal
    with more places than the scale of the type (cut) or a datetime in a date
    column (without the time), as 'column (type of the value written as type
    of the column)'. Each column is read back to Python objects one at a time.
    """
    changed = []
    for name, values in columns.items():
        series = data_frame[name]
        # NOTE: polars refuses a value of another type in these columns, so it never changes one
        if series.dtype in UNCHANGED_TYPES:
            continue
        for value, written in zip(values, series.to_list()):
            if not _same_value(value, written):
                changed.append(f'{name} ({type(value).__name__} written as {series.dtype})')
                break
    return changed


def _is_non_finite_decimal(value):
    return isinstance(value, Decimal) and not value.is_finite()


def _refuses(name, values, dtype):
    try:
        pl.DataFrame({name: values}, schema={name: dtype})
    except POLARS_ERRORS:
        return True
    return False


def _data_frame(columns, schema):
    """
    DataFrame of the columns with the archive types. When polars refuses a
    value (e.g. text in an Int64 column), the columns are built again one at
    a time to name the ones it refuses. A decimal NaN or infinity is refused
    before, because polars panics on it.
    """
    non_finite = [
        name for name, values in columns.items()
        if isinstance(schema[name], pl.Decimal) and any(map(_is_non_finite_decimal, values))
    ]
    if non_finite:
        raise ArchiveError(
            f'The values of {", ".join(non_finite)} have a decimal NaN or infinity, which polars cannot write, and '
            'their rows were not archived.'
        )
    try:
        return pl.DataFrame(columns, schema=schema)
    except POLARS_ERRORS as error:
        cause = type(error).__name__
    # NOTE: Raised outside the except, because the message of polars has the value, which would go to the logs as the
    # context of this error
    refused = [f'{name} ({schema[name]})' for name, values in columns.items() if _refuses(name, values, schema[name])]
    raise ArchiveError(
        f'Polars could not write the values of {", ".join(refused)} ({cause}), and their rows were not archived. '
        f'{DIVERGENCE_CAUSE}'
    )


def _unchanged_data_frame(columns, schema):
    """DataFrame of the columns, refused when polars changed a value (see _changed_columns)."""
    data_frame = _data_frame(columns, schema)
    changed = _changed_columns(data_frame, columns)
    if changed:
        # NOTE: The values are not in the message, which goes to the logs
        raise ArchiveError(
            f'The values of {", ".join(changed)} would change in the archive file, and their rows were not archived. '
            f'{DIVERGENCE_CAUSE}'
        )
    return data_frame


def _write_parquet(storage, folder, data_frame, statistics):
    # NOTE: The file from storage.open('wb') does not follow the write interface polars expects
    # in every storage, while save() is implemented by all of them (on S3 the upload is streamed)
    with tempfile.TemporaryFile() as temporary_file:
        data_frame.write_parquet(temporary_file, statistics=statistics)
        temporary_file.seek(0)
        path = new_parquet_path(folder)
        try:
            return storage.save(path, File(temporary_file))
        except Exception:
            _discard(storage, path)
            raise


def _discard(storage, path):
    """Removes a file that may have been written halfway, before its rows are deleted."""
    try:
        storage.delete(path)
    except Exception:
        logger.exception('The file %s could not be removed, and its rows are still in the table.', path)


def _to_parquet_value(value):
    if isinstance(value, UUID):
        return str(value)
    return value


class ByteLength(Func):
    """Size in bytes of a text, which the database reads without decompressing it (LENGTH would)."""

    function = 'OCTET_LENGTH'
    output_field = IntegerField()

    def as_sqlite(self, compiler, connection, **extra_context):
        # NOTE: OCTET_LENGTH only exists in SQLite 3.43 and later
        return super().as_sql(compiler, connection, template='LENGTH(CAST(%(expressions)s AS BLOB))', **extra_context)


def _long_columns(info):
    """Saved columns of types without a size limit (text and JSON), the ones that make a row large."""
    model = info['model']
    return [
        column for column in info['schema']
        if isinstance(field_of_path(model, column), (models.TextField, models.JSONField))
    ]


def _text_bytes(info, long_columns):
    """Database expression with the bytes in the long columns of a row (JSON as text)."""
    model = info['model']
    sizes = []
    for column in long_columns:
        text = Cast(column, TextField()) if isinstance(field_of_path(model, column), models.JSONField) else column
        sizes.append(Coalesce(ByteLength(text), Value(0)))
    return sum(sizes, Value(0))


def _values(info, rows, column_names, **expressions):
    """values() of the rows with the pk, the columns (JSON under TEXT_PREFIX) and the expressions."""
    # NOTE: JSON is archived as the text of the database: decoding and encoding it again changes numbers (1.00,
    # 0.1234567890123456789) and the text of a column that is not JSON yet (e.g. the code deployed before the migrate)
    texts = {
        f'{TEXT_PREFIX}{column}': Cast(column, TextField())
        for column in column_names if column in info['json_columns']
    }
    fields = [column for column in column_names if column not in info['json_columns']]
    return rows.values(*dict.fromkeys([info['model']._meta.pk.attname, *fields]), **texts, **expressions)


def _file_value(info, row, column):
    return _to_parquet_value(row[f'{TEXT_PREFIX}{column}' if column in info['json_columns'] else column])


def _read_long_columns(info, columns, pks):
    """
    Adds the long columns to the columns the cursor brought, reading them by
    the pks of the file so that long texts next to each other in the table do
    not all come at once in a chunk of the cursor. The rows that are no longer
    in the table or in the filter are left out. Returns the columns in the
    order of the schema and the pks of the rows that are left.
    """
    long_columns = _long_columns(info)
    if not long_columns:
        return columns, pks

    model = info['model']
    pk = model._meta.pk.attname
    rows = {}
    for start in range(0, len(pks), READ_BATCH_SIZE):
        batch = model.objects.filter(info['filter'], pk__in=pks[start:start + READ_BATCH_SIZE])
        rows.update((row[pk], row) for row in _values(info, batch, long_columns))

    kept = [index for index, row_pk in enumerate(pks) if row_pk in rows]
    if len(kept) < len(pks):
        columns = {column: [values[index] for index in kept] for column, values in columns.items()}
        pks = [pks[index] for index in kept]
    long_values = {
        column: [_file_value(info, rows[row_pk], column) for row_pk in pks]
        for column in long_columns
    }
    return {column: long_values[column] if column in long_values else columns[column] for column in info['schema']}, pks


def _write_and_delete(storage, folder, info, columns, pks, text_bytes):
    columns, pks = _read_long_columns(info, columns, pks)
    if not pks:
        # NOTE: Every row of the file left the table (or the filter) after the cursor read it
        return 0
    data_frame = _unchanged_data_frame(columns, info['schema'])
    # NOTE: The dates of the file and not of the rows, like index_files: a column that is still a date is written as a
    # datetime at midnight UTC
    dates = data_frame[info['index_field']] if info['index_field'] else pl.Series([])
    min_date, max_date = _stats_value(dates.min()), _stats_value(dates.max())
    # NOTE: Writing takes a few times the size of the frame, so the values that are now in it are dropped first
    del columns
    # NOTE: Statistics add about a quarter to the memory of writing a file of long texts, and with one row group per
    # file (the files are picked by ArchiveFile) there is nothing for them to skip
    name = _write_parquet(storage, folder, data_frame, text_bytes < FILE_TEXT_LIMIT)
    # NOTE: By the pks and not by the filter, so nothing that started to match the filter during the run is deleted
    # without being in a file. The database is the one delete() uses, also when the manager has its own
    rows = info['model'].objects.filter(pk__in=pks)
    rows = rows.using(rows._db or router.db_for_write(info['model']))
    try:
        with transaction.atomic(using=rows.db):
            rows.delete()
            ArchiveFile.objects.update_or_create(
                content_type=info['content_type'],
                path=name.removeprefix(f'{folder}/'),
                defaults={
                    'rows': len(pks),
                    'field': info['index_field'] or '',
                    'min_date': min_date,
                    'max_date': max_date,
                },
            )
    except Exception:
        # NOTE: The file is not removed: the database may still finish a COMMIT whose connection dropped, and it is then
        # the only copy of the rows
        logger.warning('The file %s was kept, and its rows may still be in the table.', name)
        raise
    return len(pks)


def archive_tables(model_names=None):
    """
    Writes the rows selected by each active policy to parquet files and
    deletes the rows of each file from the table right after writing it.
    Each file has up to rows_per_file rows (fewer when their long texts pass
    FILE_TEXT_LIMIT bytes), goes into the model folder in the storage
    and is registered in ArchiveFile. A policy that no longer
    matches its model (ArchivePolicy.model_problems), or that fails, is
    logged and skipped, and ArchiveError lists them at the end.
    """
    storage = get_storage()
    _for_each_policy(
        _policies(model_names).filter(active=True),
        partial(_archive_policy, storage),
        'Archive policy %s could not be archived.',
    )


def _archive_policy(storage, policy):
    if policy.content_type.model_class() is None:
        # NOTE: Not an error: the data of a removed model is gone with its table, and the run of every day would fail
        logger.info('Archive policy %s was skipped: its model is no longer in the project.', policy)
        return

    progress = _Progress(policy)
    ArchivePolicy.objects.filter(pk=policy.pk).update(run_started_at=progress.started_at)
    logger.info('Archive policy %s started.', policy)

    problems = policy.model_problems()
    if problems:
        raise ArchiveError(
            f'Archive policy {policy} cannot run: {"; ".join(problems)}. '
            f'{" ".join(dict.fromkeys(map(problem_hint, problems)))}'
        )

    dropped = policy.get_dropped_fields()
    if dropped:
        logger.info(
            'Archive policy %s skips the saved fields that left the model and table: %s.', policy, ', '.join(dropped)
        )

    saved_types = policy.config['schema']
    changed_types = [
        f'{column} {saved_types.get(column, "(new)")} -> {type_name}'
        for column, type_name in policy.get_column_types().items()
        if column not in saved_types or type_name != compact_type(saved_types[column])
    ]
    if changed_types:
        # NOTE: The policy keeps the types of its last save and each file the ones it was written with, so this tells
        # when the archive started to write the types of a deploy
        logger.info(
            'Archive policy %s writes columns with types other than the saved ones: %s.',
            policy,
            ', '.join(changed_types),
        )

    info = policy.get_archive_info()
    model = info['model']
    folder = model_folder(model)
    pk = model._meta.pk.attname
    long_columns = _long_columns(info)
    # NOTE: The long columns are read when each file is written, the rest comes from the cursor (what the rows were
    # when it started, like the pks), so what deleting the previous files changes in the rows (e.g. a foreign key to
    # the table itself set to null) is not written
    short_columns = [column for column in info['schema'] if column not in long_columns]

    rows = model.objects.filter(
        info['filter']
    ).order_by(*info['ordering'])

    columns, pks, text_bytes = {column: [] for column in short_columns}, [], 0
    values = _values(info, rows, short_columns, **{TEXT_BYTES: _text_bytes(info, long_columns)})
    for row in values.iterator(chunk_size=READ_BATCH_SIZE):
        for column in short_columns:
            columns[column].append(_file_value(info, row, column))
        pks.append(row[pk])
        text_bytes += row[TEXT_BYTES]

        # NOTE: The text limit does not close a file of a single row: for a frame of one row polars takes about 20
        # times the size of a long text to write it, against about 5 times with more rows
        if len(pks) == info['rows_per_file'] or (text_bytes >= FILE_TEXT_LIMIT and len(pks) > 1):
            progress.add(_write_and_delete(storage, folder, info, columns, pks, text_bytes))
            columns, pks, text_bytes = {column: [] for column in short_columns}, [], 0

    if pks:
        # NOTE: The loop ended without writing the last rows
        progress.add(_write_and_delete(storage, folder, info, columns, pks, text_bytes))

    finished_at = timezone.now()
    ArchivePolicy.objects.filter(pk=policy.pk).update(run_finished_at=finished_at)
    logger.info(
        'Archive policy %s finished: %s rows in %s files, in %s.',
        policy, progress.rows, progress.files, finished_at - progress.started_at,
    )


class _Progress:
    """What a policy archived in the run, logged at most once per PROGRESS_LOG_INTERVAL."""

    def __init__(self, policy):
        self.policy = policy
        self.started_at = self.logged_at = timezone.now()
        self.files = self.rows = 0

    def add(self, rows):
        if not rows:
            return
        self.files += 1
        self.rows += rows
        now = timezone.now()
        if now - self.logged_at >= PROGRESS_LOG_INTERVAL:
            self.logged_at = now
            logger.info(
                'Archive policy %s: %s rows in %s files so far, in %s.',
                self.policy, self.rows, self.files, now - self.started_at,
            )


def index_files(model_names=None):
    """
    Registers in ArchiveFile the archive files that are not there yet (e.g.
    written before the index existed) and removes those that are no longer in
    the storage. Files indexed by another field (e.g. before the ordering
    changed) are read again. A policy that fails is logged and skipped, and
    ArchiveError lists them at the end.
    """
    _for_each_policy(_policies(model_names), _index_policy_files, 'The archive files of %s could not be indexed.')


def _index_policy_files(policy):
    if policy.content_type.model_class() is None:
        logger.warning('Archive policy %s was not indexed: its model is not in the project.', policy)
        return

    model = policy.content_type.model_class()
    index_field = policy.get_index_field()
    files = ArchiveFile.objects.filter(content_type=policy.content_type)
    # NOTE: The index is read before listing the storage, so a file that the archive registers in between is not
    # taken for removed
    indexed = dict(files.values_list('path', 'field'))
    folder = ArchiveFolder(model)
    paths = folder.paths()

    removed = sorted(set(indexed) - set(paths))
    for start in range(0, len(removed), INDEX_BATCH_SIZE):
        files.filter(path__in=removed[start:start + INDEX_BATCH_SIZE]).delete()

    missing = [path for path in paths if indexed.get(path) != (index_field or '')]
    read = 0
    for start in range(0, len(missing), INDEX_BATCH_SIZE):
        batch = missing[start:start + INDEX_BATCH_SIZE]
        archive_files = _read_archive_files(folder, policy.content_type, index_field, batch)
        read += len(archive_files)
        with transaction.atomic():
            files.filter(path__in=[archive_file.path for archive_file in archive_files]).delete()
            ArchiveFile.objects.bulk_create(archive_files, ignore_conflicts=True)

    if missing and not read and len(missing) == len(paths):
        raise ArchiveError(f'None of the {len(missing)} archive files of {policy} could be read.')

    policy.indexed_at = timezone.now()
    policy.save(update_fields=['indexed_at'])


def _read_archive_files(folder, content_type, index_field, paths):
    """ArchiveFile of each path with its rows and range, skipping (with a log) the files that cannot be read."""
    try:
        return _read_file_stats(folder, content_type, index_field, paths)
    except READ_ERRORS:
        if len(paths) > 1:
            # NOTE: One bad file fails the whole batch, so the files are read one by one to skip only that one
            return [
                archive_file
                for path in paths
                for archive_file in _read_archive_files(folder, content_type, index_field, [path])
            ]
        logger.exception('Archive file %s/%s could not be indexed.', folder.folder, paths[0])
        return []


def _read_file_stats(folder, content_type, index_field, paths):
    sources = folder.sources(paths)
    path_of = dict(zip(sources, paths))
    frame = folder.read(sources)
    aggregations = [pl.len().alias('rows')]
    # NOTE: The batch has the columns of its newest file, and older files without the index field get no range (the
    # admin warns that they are not listed)
    if index_field and index_field in frame.collect_schema():
        aggregations += [pl.col(index_field).min().alias('min_date'), pl.col(index_field).max().alias('max_date')]

    stats = frame.group_by(FILE_COLUMN).agg(aggregations).collect()
    return [
        ArchiveFile(
            content_type=content_type,
            path=path_of[row[FILE_COLUMN]],
            rows=row['rows'],
            field=index_field or '',
            min_date=_stats_value(row.get('min_date')),
            max_date=_stats_value(row.get('max_date')),
        )
        for row in stats.iter_rows(named=True)
    ]


def _stats_value(value):
    if settings.USE_TZ and isinstance(value, datetime) and timezone.is_naive(value):
        # NOTE: Like ArchiveQuery, a datetime column without time zone holds UTC
        value = value.replace(tzinfo=dt_timezone.utc)
    return index_value(value)
