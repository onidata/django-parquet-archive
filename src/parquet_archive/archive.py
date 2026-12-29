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

# Bytes of TextField and JSONField in a file, which takes a few times its texts in memory to be written
FILE_TEXT_LIMIT = 64 * 1024 * 1024

TEXT_BYTES = 'archive_text_bytes'

TEXT_PREFIX = 'parquet_archive_text_'

UNCHANGED_TYPES = (pl.String, pl.Boolean, pl.Int64)

# NOTE: Without PanicException: polars turns a signal received while it converts the values into a panic, so catching it
# would also catch SoftTimeLimitExceeded and KeyboardInterrupt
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


def _hit_time_limit(error):
    """Whether the error comes from the soft time limit, which a COMMIT replaces with an error of the database."""
    while error and not isinstance(error, SoftTimeLimitExceeded):
        error = error.__context__
    return error is not None


def _for_each_policy(policies, run, failure):
    """Runs each policy, logging the ones that fail, and raises ArchiveError with them at the end."""
    errors = {}
    for policy in policies:
        try:
            run(policy)
        except Exception as error:
            if _hit_time_limit(error):
                # NOTE: Going on, the hard time limit could kill the worker between writing a file and deleting its rows
                raise SoftTimeLimitExceeded from error
            logger.exception(failure, policy)
            # NOTE: The error is kept until the end, and its frames would keep the rows of the policy in memory
            traceback.clear_frames(error.__traceback__)
            errors[str(policy)] = error
            # NOTE: A connection dropped by the server would fail every next policy
            for connection in connections.all(initialized_only=True):
                if not connection.in_atomic_block:
                    connection.close_if_unusable_or_obsolete()
    if errors:
        raise ArchiveError(f'Archive policies that failed: {", ".join(errors)}.') from next(iter(errors.values()))


def _instant(value):
    """Midnight of a date, and a datetime with time zone in UTC, without it."""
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
    """Compares numbers by value (1.10 is 1.1) and datetimes by instant."""
    if isinstance(value, datetime) or isinstance(written, datetime):
        return _instant(value) == _instant(written)
    if _is_nan(value) or _is_nan(written):
        return _is_nan(value) and _is_nan(written)
    return _number(value) == _number(written)


def _changed_columns(data_frame, columns):
    """Columns whose values polars changed, e.g. a decimal cut by the scale of the type, with both types."""
    changed = []
    for name, values in columns.items():
        series = data_frame[name]
        # polars refuses a value of another type in these columns instead of changing it, but True, which is 1 in Int64
        if series.dtype in UNCHANGED_TYPES:
            continue
        for value, written in zip(values, series.to_list()):
            if not _same_value(value, written):
                changed.append(f'{name} ({type(value).__name__} written as {series.dtype})')
                break
    return changed


def _refuses(name, values, dtype):
    try:
        pl.DataFrame({name: values}, schema={name: dtype})
    except POLARS_ERRORS:
        return True
    return False


def _data_frame(columns, schema):
    """DataFrame of the columns with the archive types, or an ArchiveError with the columns that polars refuses."""
    # NOTE: polars panics on a decimal NaN or infinity
    non_finite = [
        name for name, values in columns.items()
        if isinstance(schema[name], pl.Decimal)
        and any(isinstance(value, Decimal) and not value.is_finite() for value in values)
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
    # NOTE: Raised outside the except: the message of polars has the value, which would go to the logs as the context
    refused = [f'{name} ({schema[name]})' for name, values in columns.items() if _refuses(name, values, schema[name])]
    raise ArchiveError(
        f'Polars could not write the values of {", ".join(refused)} ({cause}), and their rows were not archived. '
        f'{DIVERGENCE_CAUSE}'
    )


def _unchanged_data_frame(columns, schema):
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
    # NOTE: polars does not write to the file of storage.open('wb') in every storage, and save() works in all of them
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
    except Exception as error:
        logger.exception('The file %s could not be removed, and its rows are still in the table.', path)
        if isinstance(error, SoftTimeLimitExceeded):
            raise


class ByteLength(Func):
    """Size in bytes of a text, which the database reads without decompressing it (LENGTH would)."""

    function = 'OCTET_LENGTH'
    output_field = IntegerField()

    def as_sqlite(self, compiler, connection, **extra_context):
        # NOTE: OCTET_LENGTH only exists in SQLite 3.43 and later
        return super().as_sql(compiler, connection, template='LENGTH(CAST(%(expressions)s AS BLOB))', **extra_context)


def _long_columns(info):
    """Saved text and JSON columns, the ones without a size limit."""
    model = info['model']
    return [
        column for column in info['schema']
        if isinstance(field_of_path(model, column), (models.TextField, models.JSONField))
    ]


def _text_bytes(info, long_columns):
    """Database expression with the bytes in the long columns of a row (JSON as text)."""
    texts = [Cast(column, TextField()) if column in info['json_columns'] else column for column in long_columns]
    return sum((Coalesce(ByteLength(text), Value(0)) for text in texts), Value(0))


def _values(info, rows, column_names, **expressions):
    # NOTE: JSON is read as the text of the database: decoding and encoding it again changes numbers (1.00,
    # 0.1234567890123456789) and the text of a column that is not JSON yet (the code deployed before the migrate)
    texts = {
        f'{TEXT_PREFIX}{column}': Cast(column, TextField())
        for column in column_names if column in info['json_columns']
    }
    fields = [column for column in column_names if column not in info['json_columns']]
    return rows.values(*dict.fromkeys([info['model']._meta.pk.attname, *fields]), **texts, **expressions)


def _file_value(info, row, column):
    value = row[f'{TEXT_PREFIX}{column}' if column in info['json_columns'] else column]
    return str(value) if isinstance(value, UUID) else value


def _read_long_columns(info, columns, pks):
    """
    Adds the long columns to the ones of the cursor and leaves out the rows
    that are no longer in the table or in the filter. Read by the pks of the
    file, the long texts do not come all at once in a chunk of the cursor.
    """
    long_columns = _long_columns(info)
    model = info['model']
    pk = model._meta.pk.attname
    rows = {}
    for start in range(0, len(pks), READ_BATCH_SIZE):
        batch = model.objects.filter(info['recheck_filter'], pk__in=pks[start:start + READ_BATCH_SIZE])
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
        return 0
    data_frame = _unchanged_data_frame(columns, info['schema'])
    # NOTE: The dates of the file and not of the rows: a column that is still a date in the database is written as
    # midnight UTC
    dates = data_frame[info['index_field']] if info['index_field'] else pl.Series([])
    min_date, max_date = _stats_value(dates.min()), _stats_value(dates.max())
    # The values are now in the frame, and writing it takes a few times its size
    del columns
    # Statistics add about a quarter to the memory of writing long texts, and the files are picked by ArchiveFile
    name = _write_parquet(storage, folder, data_frame, text_bytes < FILE_TEXT_LIMIT)
    # NOTE: By the pks and not by the filter, which a row that is in no file may have started to match during the run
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
    Writes the rows of each active policy to parquet files, deleting the rows
    of each file right after writing it.
    """
    storage = get_storage()
    _for_each_policy(
        _policies(model_names).filter(active=True),
        partial(_archive_policy, storage),
        'Archive policy %s could not be archived.',
    )


def _archive_policy(storage, policy):
    if policy.content_type.model_class() is None:
        # Not an error: the table is gone with the model, and the run of every day would fail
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
    # NOTE: Only the long columns are read when each file is written: the delete of the previous files may have changed
    # the others (e.g. a foreign key to the table itself set to null)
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

        # NOTE: The text limit does not close a file of one row: polars takes about 20 times the size of a long text to
        # write it, and about 5 times with more rows
        if len(pks) == info['rows_per_file'] or (text_bytes >= FILE_TEXT_LIMIT and len(pks) > 1):
            progress.add(_write_and_delete(storage, folder, info, columns, pks, text_bytes))
            columns, pks, text_bytes = {column: [] for column in short_columns}, [], 0

    if pks:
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
    Registers the files missing in ArchiveFile or indexed by another field,
    and removes the ones no longer in the storage.
    """
    _for_each_policy(_policies(model_names), _index_policy_files, 'The archive files of %s could not be indexed.')


def _index_policy_files(policy):
    model = policy.content_type.model_class()
    if model is None:
        logger.warning('Archive policy %s was not indexed: its model is not in the project.', policy)
        return

    index_field = policy.get_index_field()
    files = ArchiveFile.objects.filter(content_type=policy.content_type)
    # NOTE: Read before listing the storage, otherwise a file registered in between would be taken for removed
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

    if files.exclude(field=index_field or '').exists():
        # NOTE: With the request of the admin still pending, it is only queued again after INDEXING_RETRY_AFTER, and not
        # on every page
        return

    policy.indexed_at = timezone.now()
    policy.save(update_fields=['indexed_at'])


def _read_archive_files(folder, content_type, index_field, paths):
    """ArchiveFile of each path, skipping (with a log) the files that cannot be read."""
    try:
        return _read_file_stats(folder, content_type, index_field, paths)
    except READ_ERRORS:
        if len(paths) > 1:
            # One bad file fails the whole batch, so they are read one by one to skip only that one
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
