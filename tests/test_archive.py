import json
import posixpath
from datetime import date, datetime, timedelta, timezone as dt_timezone
from decimal import Decimal
from unittest import skipIf, skipUnless
from unittest.mock import patch
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import polars as pl
from celery.exceptions import SoftTimeLimitExceeded
from polars.exceptions import PanicException

from dateutil.relativedelta import relativedelta
from freezegun import freeze_time
from parameterized import parameterized

from django.contrib.contenttypes.models import ContentType
from django.core.files.base import ContentFile
from django.core.files.storage import InMemoryStorage
from django.db import IntegrityError, OperationalError, connection, transaction
from django.db.models.signals import post_delete
from django.test import SimpleTestCase, TestCase, TransactionTestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from parquet_archive import archive
from parquet_archive.archive import ArchiveError, archive_tables, index_files
from parquet_archive.conf import get_storage
from parquet_archive.models import ArchiveFile, ArchivePolicy
from parquet_archive.query import ArchiveFolder
from parquet_archive.schema import TIMESTAMPED_FILE_REGEX
from parquet_archive.tasks import archive_tables_task, index_files_task
from tests.base import (
    API_REQUEST_CONFIG, PAYMENT_CONFIG, SAVED_COLUMNS, ArchiveStorageMixin, create_policy, save_parquet
)
from tests.example.models import ApiRequest, Attachment, Customer, Delivery, Event, Order, Payment, Tag


class ArchiveTablesTest(ArchiveStorageMixin, TestCase):

    def setUp(self):
        super().setUp()
        create_policy()
        now = timezone.now()
        self.customer = Customer.objects.create(name='Alice')
        self.old_requests = [
            ApiRequest.objects.create(
                requested_at=now - relativedelta(months=months), method='post', amount=Decimal('10.50'),
                customer=self.customer,
            )
            for months in (4, 5, 6)
        ]
        self.recent = ApiRequest.objects.create(requested_at=now - relativedelta(months=3) + relativedelta(hours=1))

    def _read_parquets(self):
        storage = get_storage()
        files = ArchiveFolder(ApiRequest).paths()
        frames = []
        for file in files:
            with storage.open(f'apirequest/{file}', 'rb') as parquet_file:
                frames.append(pl.read_parquet(parquet_file))
        return files, pl.concat(frames)

    def test_policy_that_fails_does_not_stop_the_others(self):
        create_policy(Payment, config={**PAYMENT_CONFIG, 'ordering': ['-gone_on']})

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs, \
                self.assertRaises(ArchiveError) as raised:
            archive_tables()

        self.assertEqual(list(ApiRequest.objects.all()), [self.recent])
        self.assertEqual(str(raised.exception), 'Archive policies that failed: example.payment.')
        self.assertIn('Archive policy example.payment could not be archived.', logs.output[0])

    def test_policy_whose_model_was_removed_is_skipped(self):
        gone = ContentType.objects.create(app_label='example', model='gone')
        ArchivePolicy.objects.create(content_type=gone, config=API_REQUEST_CONFIG)

        with self.assertLogs('parquet_archive.archive', level='INFO') as logs:
            archive_tables()

        self.assertEqual(list(ApiRequest.objects.all()), [self.recent])
        self.assertEqual([line for line in logs.output if 'example.gone' in line], [
            'INFO:parquet_archive.archive:Archive policy example.gone was skipped: its model is no longer in the '
            'project.'
        ])

    def test_type_changed_in_the_model_is_archived_with_the_current_type(self):
        ApiRequest.objects.filter(pk=self.old_requests[0].pk).update(amount=Decimal('123456.78'))
        policy = ArchivePolicy.objects.get()
        policy.config['schema']['amount'] = 'Decimal(4,1)'
        policy.save()

        with self.assertLogs('parquet_archive.archive', level='INFO') as logs:
            archive_tables()

        policy.refresh_from_db()
        _, data_frame = self._read_parquets()
        self.assertEqual(list(ApiRequest.objects.all()), [self.recent])
        self.assertEqual(policy.config['schema']['amount'], 'Decimal(4,1)')
        self.assertEqual(data_frame.schema['amount'], pl.Decimal(precision=14, scale=2))
        self.assertIn(Decimal('123456.78'), data_frame['amount'].to_list())
        self.assertIn(
            'INFO:parquet_archive.archive:Archive policy example.apirequest writes columns with types other than the '
            'saved ones: amount Decimal(4,1) -> Decimal(14,2).',
            logs.output
        )

    @parameterized.expand([
        ('amount', 'Decimal(18,4)', '1.2345', 'Decimal(14,2)'),
        ('reference_date', 'Datetime', '2024-01-01 10:30:00', 'Date'),
    ])
    @skipIf(connection.vendor == 'postgresql', 'PostgreSQL leaves the narrowing to the write guard')
    def test_type_narrowed_in_the_model_stops_the_table_until_the_policy_is_saved(
        self, column, saved_type, database_value, current_type
    ):
        policy = ArchivePolicy.objects.get()
        policy.config['schema'][column] = saved_type
        policy.save()
        with connection.cursor() as cursor:
            cursor.execute(
                f'UPDATE example_apirequest SET {column} = %s WHERE id = %s',
                [database_value, self.old_requests[0].pk.hex],
            )

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        self.assertEqual(ApiRequest.objects.count(), 4)
        self.assertIn(
            f'{column} is saved as {saved_type} but the field is now {current_type}, which could cut the values',
            logs.output[0]
        )

    @parameterized.expand([
        ('amount', 'Decimal(18,4)', 'numeric(18,4)', '1.2345'),
        ('reference_date', 'Datetime', 'timestamp with time zone', '2024-01-01 10:30:00+00'),
    ])
    @skipUnless(connection.vendor == 'postgresql', 'only PostgreSQL reads the values as the database has them')
    def test_type_narrowed_in_the_model_is_stopped_by_the_write_guard_on_postgresql(
        self, column, saved_type, database_type, database_value
    ):
        policy = ArchivePolicy.objects.get()
        policy.config['schema'][column] = saved_type
        policy.save()
        with connection.cursor() as cursor:
            cursor.execute('SET CONSTRAINTS ALL IMMEDIATE')
            cursor.execute(f'ALTER TABLE example_apirequest ALTER COLUMN {column} TYPE {database_type}')
            cursor.execute(
                f'UPDATE example_apirequest SET {column} = %s WHERE id = %s', [database_value, self.old_requests[0].pk]
            )

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        self.assertEqual(ApiRequest.objects.count(), 4)
        self.assertIn(f'The values of {column}', logs.output[0])

    def test_policy_saved_with_the_current_types_logs_nothing(self):
        with self.assertLogs('parquet_archive.archive', level='INFO') as logs:
            archive_tables()

        self.assertEqual(list(ApiRequest.objects.all()), [self.recent])
        self.assertFalse([line for line in logs.output if 'started' not in line and 'finished' not in line])

    def test_soft_time_limit_stops_the_run_before_the_next_tables(self):
        create_policy(Payment, config=PAYMENT_CONFIG)
        Payment.objects.create(paid_on=date(2020, 1, 1))

        with patch('parquet_archive.archive._write_parquet', side_effect=SoftTimeLimitExceeded), \
                self.assertRaises(SoftTimeLimitExceeded):
            archive_tables()

        self.assertEqual((ApiRequest.objects.count(), Payment.objects.count()), (4, 1))

    def test_values_that_the_archive_types_would_change_are_not_archived(self):
        ApiRequest.objects.filter(pk=self.old_requests[0].pk).update(amount=Decimal('10.55'))
        types = {**ArchivePolicy.objects.get().get_column_types(), 'amount': 'Decimal(14,1)', 'requested_at': 'Date'}

        with patch.object(ArchivePolicy, 'get_column_types', return_value=types), \
                self.assertLogs('parquet_archive.archive', level='ERROR') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        self.assertEqual(ApiRequest.objects.count(), 4)
        self.assertEqual(ArchiveFolder(ApiRequest).paths(), [])
        self.assertIn(
            'The values of requested_at (datetime written as Date), amount (Decimal written as Decimal(precision=14, '
            'scale=1)) would change in the archive file',
            logs.output[0]
        )

    def test_values_that_polars_refuses_are_not_archived_nor_logged(self):
        ApiRequest.objects.filter(pk=self.old_requests[0].pk).update(status_code=987654321)
        types = {**ArchivePolicy.objects.get().get_column_types(), 'status_code': 'String'}

        with patch.object(ArchivePolicy, 'get_column_types', return_value=types), \
                self.assertLogs('parquet_archive.archive', level='ERROR') as logs, \
                self.assertRaises(ArchiveError) as raised:
            archive_tables()

        self.assertEqual(ApiRequest.objects.count(), 4)
        self.assertEqual(ArchiveFolder(ApiRequest).paths(), [])
        self.assertIn('Polars could not write the values of status_code (String) (TypeError)', logs.output[0])
        self.assertNotIn('987654321', logs.output[0])
        self.assertIsNone(raised.exception.__cause__.__context__)

    def test_decimal_nan_stops_only_its_policy(self):
        create_policy(Payment, config=PAYMENT_CONFIG)
        Payment.objects.create(paid_on=date(2020, 1, 1))
        file_value = archive._file_value

        def nan_amount(info, row, column):
            return Decimal('NaN') if column == 'amount' else file_value(info, row, column)

        with patch.object(archive, '_file_value', nan_amount), \
                self.assertLogs('parquet_archive.archive', level='ERROR') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        self.assertEqual((ApiRequest.objects.count(), Payment.objects.count()), (4, 0))
        self.assertIn('The values of amount have a decimal NaN or infinity', logs.output[0])

    def test_panic_of_polars_stops_the_run(self):
        create_policy(Payment, config=PAYMENT_CONFIG)
        Payment.objects.create(paid_on=date(2020, 1, 1))

        with patch.object(archive.pl, 'DataFrame', side_effect=PanicException('interrupted')), \
                self.assertRaises(PanicException):
            archive_tables()

        self.assertEqual((ApiRequest.objects.count(), Payment.objects.count()), (4, 1))

    def test_values_that_fit_a_narrower_type_are_archived(self):
        types = {**ArchivePolicy.objects.get().get_column_types(), 'amount': 'Decimal(14,1)'}

        with patch.object(ArchivePolicy, 'get_column_types', return_value=types):
            archive_tables()

        self.assertEqual(list(ApiRequest.objects.all()), [self.recent])

    def test_dates_of_the_index_are_the_ones_written_in_the_file(self):
        file_value = archive._file_value

        def date_of_a_column_not_migrated(info, row, column):
            value = file_value(info, row, column)
            return value.date() if column == 'requested_at' else value

        with patch('parquet_archive.archive._file_value', side_effect=date_of_a_column_not_migrated):
            archive_tables()

        dates = list(ArchiveFile.objects.order_by('path').values_list('path', 'min_date', 'max_date'))
        ArchiveFile.objects.all().delete()
        index_files()
        self.assertEqual(
            list(ArchiveFile.objects.order_by('path').values_list('path', 'min_date', 'max_date')), dates
        )

    @parameterized.expand([
        ('one_of_the_fields', ['requested_at', 'gone_at']),
        ('the_only_field', ['gone_at']),
    ])
    def test_policy_whose_filter_field_left_the_model_is_not_archived(self, _, fields):
        policy = ArchivePolicy.objects.get()
        policy.config['filter']['fields'] = fields
        policy.save()

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        self.assertEqual(ApiRequest.objects.count(), 4)
        self.assertIn('gone_at is no longer in the model', logs.output[0])

    def test_writes_parquets_and_deletes_old_rows(self):
        archive_tables()

        files, data_frame = self._read_parquets()
        self.assertEqual([posixpath.dirname(file) for file in files], ['', ''])
        for file in files:
            self.assertRegex(posixpath.basename(file), TIMESTAMPED_FILE_REGEX)
        self.assertEqual(sorted(data_frame['id'].to_list()), sorted(str(request.id) for request in self.old_requests))
        self.assertEqual(data_frame['amount'].to_list(), [Decimal('10.50')] * 3)
        self.assertEqual(data_frame['customer_id'].to_list(), [self.customer.id] * 3)
        self.assertEqual(list(ApiRequest.objects.values_list('id', flat=True)), [self.recent.id])

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_writes_json_as_text_and_duration(self):
        ArchivePolicy.objects.update(config={
            **API_REQUEST_CONFIG,
            'schema': {**API_REQUEST_CONFIG['schema'], 'headers': 'Json', 'duration': 'Duration'},
        })
        ApiRequest.objects.filter(id=self.old_requests[0].id).update(
            headers={'Authorization': 'Bearer abc', 'attempts': 2}, duration=timedelta(seconds=1, milliseconds=500)
        )

        archive_tables()

        _, data_frame = self._read_parquets()
        row = data_frame.filter(pl.col('id') == str(self.old_requests[0].id)).row(0, named=True)
        self.assertEqual(data_frame.schema['duration'], pl.Duration(time_unit='us'))
        self.assertEqual(json.loads(row['headers']), {'Authorization': 'Bearer abc', 'attempts': 2})
        self.assertEqual(row['duration'], timedelta(seconds=1, milliseconds=500))

    def test_failure_halfway_does_not_duplicate_the_archive(self):
        write_parquet = archive._write_parquet
        calls = []

        def fail_on_second_file(*args):
            calls.append(args)
            if len(calls) == 2:
                raise ConnectionError('S3 unavailable')
            return write_parquet(*args)

        with patch('parquet_archive.archive._write_parquet', side_effect=fail_on_second_file), \
                self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError) as raised:
            archive_tables()

        self.assertIsInstance(raised.exception.__cause__, ConnectionError)
        tracebacks = [raised.exception.__cause__.__traceback__]
        while tracebacks[-1].tb_next:
            tracebacks.append(tracebacks[-1].tb_next)
        file_frame = next(tb.tb_frame for tb in tracebacks if tb.tb_frame.f_code.co_name == '_write_and_delete')
        self.assertNotIn('data_frame', file_frame.f_locals)
        self.assertEqual(ApiRequest.objects.count(), 2)

        archive_tables()

        files, data_frame = self._read_parquets()
        self.assertEqual(len(files), 2)
        self.assertEqual(sorted(ArchiveFile.objects.values_list('path', flat=True)), sorted(files))
        self.assertEqual(sorted(data_frame['id'].to_list()), sorted(str(request.id) for request in self.old_requests))
        self.assertEqual(list(ApiRequest.objects.values_list('id', flat=True)), [self.recent.id])

    @parameterized.expand([
        ('storage', InMemoryStorage, 'save'),
        ('index', type(ArchiveFile.objects), 'update_or_create'),
    ])
    def test_rows_of_the_file_that_fails_stay_in_the_table(self, _, owner, method):
        original = getattr(owner, method)
        calls = []

        def fail_on_second_file(*args, **kwargs):
            calls.append(args)
            if len(calls) == 2:
                raise ConnectionError('unavailable')
            return original(*args, **kwargs)

        with patch.object(owner, method, fail_on_second_file), \
                self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError):
            archive_tables()

        self.assertEqual(ApiRequest.objects.count(), 2)
        self.assertEqual(ArchiveFile.objects.count(), 1)
        self.assertIsNone(ArchivePolicy.objects.get().run_finished_at)

    def test_storage_receives_the_file_from_the_start(self):
        positions = []

        def save(storage, name, content):
            positions.append(content.tell())
            return name

        with patch.object(InMemoryStorage, 'save', save):
            archive_tables()

        self.assertEqual(positions, [0, 0])

    def test_archived_row_is_set_to_null_in_the_rows_that_stay(self):
        ApiRequest.objects.filter(pk=self.recent.pk).update(retry_of=self.old_requests[0])

        archive_tables()

        self.assertIsNone(ApiRequest.objects.get().retry_of_id)

    def test_archives_the_rows_with_any_of_the_dates_of_the_filter_before_the_cutoff(self):
        ArchivePolicy.objects.update(config={
            **API_REQUEST_CONFIG,
            'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['requested_at', 'reference_date']},
        })
        ApiRequest.objects.filter(pk=self.recent.pk).update(reference_date=date(2020, 1, 1))

        archive_tables()

        self.assertFalse(ApiRequest.objects.exists())

    def test_file_whose_rows_could_not_be_deleted_is_kept_and_logged(self):
        def refuse(**kwargs):
            raise OperationalError('canceling statement due to statement timeout')

        post_delete.connect(refuse, sender=ApiRequest)
        self.addCleanup(post_delete.disconnect, refuse, sender=ApiRequest)
        with self.assertLogs('parquet_archive.archive', level='WARNING') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        path, = ArchiveFolder(ApiRequest).paths()
        self.assertIn(path, logs.output[0])
        self.assertFalse(ArchiveFile.objects.exists())
        self.assertEqual(ApiRequest.objects.count(), 4)

    def test_file_written_halfway_is_removed(self):
        storage_class = type(get_storage())
        save = storage_class.save

        def save_half(storage, name, content):
            save(storage, name, ContentFile(content.read()[:-20]))
            raise OSError('No space left on device')

        with patch.object(storage_class, 'save', save_half), \
                self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError):
            archive_tables()

        self.assertEqual(ArchiveFolder(ApiRequest).paths(), [])

    def test_does_not_delete_row_that_starts_matching_the_filter_during_the_run(self):
        write_parquet = archive._write_parquet
        created_during = []

        def create_row_during_the_run(*args):
            if not created_during:
                created_during.append(ApiRequest.objects.create(requested_at=timezone.now() - relativedelta(years=1)))
            return write_parquet(*args)

        with patch('parquet_archive.archive._write_parquet', side_effect=create_row_during_the_run):
            archive_tables()

        _, data_frame = self._read_parquets()
        self.assertNotIn(str(created_during[0].id), data_frame['id'].to_list())
        self.assertTrue(ApiRequest.objects.filter(id=created_during[0].id).exists())

    def test_row_that_follows_a_parent_archived_in_a_previous_file_keeps_its_link(self):
        ApiRequest.objects.all().delete()
        old = timezone.now() - relativedelta(years=1)
        parents = [ApiRequest.objects.create(requested_at=old + timedelta(days=index)) for index in range(2)]
        children = [ApiRequest.objects.create(requested_at=timezone.now(), retry_of=parent) for parent in parents]
        policy = ArchivePolicy.objects.get()
        policy.config['filter']['fields'] = ['requested_at', 'retry_of__requested_at']
        policy.config['ordering'] = ['requested_at']
        policy.save()

        archive_tables()

        _, data_frame = self._read_parquets()
        self.assertEqual(dict(data_frame.select('id', 'retry_of_id').iter_rows()), {
            **{str(parent.pk): None for parent in parents},
            **{str(child.pk): str(child.retry_of_id) for child in children},
        })
        self.assertFalse(ApiRequest.objects.exists())

    def test_deletes_one_batch_per_file(self):
        with CaptureQueriesContext(connection) as queries:
            archive_tables()

        deletes = [
            query for query in queries.captured_queries if query['sql'].startswith('DELETE FROM "example_apirequest"')
        ]
        self.assertEqual(len(deletes), 2)

    def test_registers_each_file_with_its_rows_and_the_range_of_the_index_field(self):
        archive_tables()

        files, _ = self._read_parquets()
        newest, oldest = (request.requested_at for request in (self.old_requests[0], self.old_requests[2]))
        registered = ArchiveFile.objects.order_by('-max_date').values_list(
            'path', 'rows', 'field', 'min_date', 'max_date'
        )
        self.assertEqual(sorted(path for path, *_ in registered), sorted(files))
        self.assertEqual([values for _, *values in registered], [
            [2, 'requested_at', self.old_requests[1].requested_at, newest],
            [1, 'requested_at', oldest, oldest],
        ])

    def test_without_index_field_registers_the_file_without_range(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'ordering': ['status_code']})

        archive_tables()

        self.assertEqual(
            sorted(ArchiveFile.objects.values_list('rows', 'field', 'min_date', 'max_date')),
            [(1, '', None, None), (2, '', None, None)]
        )

    def test_deletes_by_primary_key_even_without_it_in_the_columns(self):
        schema = {field: type_name for field, type_name in API_REQUEST_CONFIG['schema'].items() if field != 'id'}
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'schema': {'pk': 'String', **schema}})
        spec = {'exclude': ['headers', 'duration', 'external_code']}

        with self.settings(PARQUET_ARCHIVE_COLUMNS={'example.apirequest': spec}):
            archive_tables()

        _, data_frame = self._read_parquets()
        self.assertNotIn('id', data_frame.columns)
        self.assertEqual(data_frame.height, 3)
        self.assertEqual(list(ApiRequest.objects.values_list('id', flat=True)), [self.recent.id])

    def test_closes_the_file_at_the_text_limit_only_with_more_than_one_row(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000})
        ApiRequest.objects.filter(id=self.old_requests[0].id).update(body='x' * 100)

        with patch.object(archive, 'FILE_TEXT_LIMIT', 100):
            archive_tables()

        _, data_frame = self._read_parquets()
        self.assertEqual(list(ArchiveFile.objects.order_by('-max_date').values_list('rows', flat=True)), [2, 1])
        self.assertEqual(sorted(data_frame['id'].to_list()), sorted(str(request.id) for request in self.old_requests))
        self.assertEqual(data_frame['body'].str.len_chars().max(), 100)

    @override_settings(PARQUET_ARCHIVE_COLUMNS={'example.apirequest': {'exclude': ['duration', 'external_code']}})
    def test_counts_the_json_text_in_the_limit(self):
        ArchivePolicy.objects.update(config={
            **API_REQUEST_CONFIG, 'rows_per_file': 3000, 'schema': {**API_REQUEST_CONFIG['schema'], 'headers': 'Json'},
        })
        ApiRequest.objects.filter(id=self.old_requests[1].id).update(headers={'token': 'x' * 100})

        with patch.object(archive, 'FILE_TEXT_LIMIT', 100):
            archive_tables()

        self.assertEqual(list(ArchiveFile.objects.order_by('-max_date').values_list('rows', flat=True)), [2, 1])

    def test_writes_the_rows_in_the_order_of_the_policy(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000})
        ApiRequest.objects.all().delete()
        now = timezone.now()
        # The order of the policy is the reverse of the order of the pks
        requests = [
            ApiRequest.objects.create(
                id=UUID(int=number), requested_at=now - relativedelta(months=7 - number), body=f'body {number}'
            )
            for number in (1, 2, 3)
        ]

        with patch.object(archive, 'READ_BATCH_SIZE', 2):
            archive_tables()

        _, data_frame = self._read_parquets()
        self.assertEqual(data_frame['id'].to_list(), [str(request.id) for request in reversed(requests)])
        self.assertEqual(data_frame['body'].to_list(), ['body 3', 'body 2', 'body 1'])

    @override_settings(
        PARQUET_ARCHIVE_COLUMNS={'example.apirequest': {'exclude': ['headers', 'duration', 'external_code']}}
    )
    def test_writes_null_in_a_long_column_without_a_value(self):
        schema = {**API_REQUEST_CONFIG['schema'], 'headers__missing': 'Json'}
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000, 'schema': schema})

        archive_tables()

        _, data_frame = self._read_parquets()
        self.assertEqual(data_frame['headers__missing'].to_list(), [None, None, None])

    def test_the_cursor_does_not_bring_the_long_columns(self):
        with CaptureQueriesContext(connection) as queries:
            archive_tables()

        cursor_sql = next(query['sql'] for query in queries.captured_queries if 'archive_text_bytes' in query['sql'])
        # Only inside the expression of its size
        self.assertEqual(cursor_sql.split(' FROM ')[0].count('"body"'), 1)

    def test_keeps_the_foreign_key_to_a_row_archived_in_an_earlier_file(self):
        parent, _, child = self.old_requests
        ApiRequest.objects.filter(id=child.id).update(retry_of=parent)

        archive_tables()

        _, data_frame = self._read_parquets()
        row = data_frame.filter(pl.col('id') == str(child.id)).row(0, named=True)
        self.assertEqual(row['retry_of_id'], str(parent.id))

    def test_closes_the_file_after_the_text_limit_and_starts_the_count_again(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000})
        now = timezone.now()
        ApiRequest.objects.bulk_create([
            ApiRequest(requested_at=now - relativedelta(months=7 + number)) for number in range(2)
        ])
        ApiRequest.objects.filter(id=self.old_requests[0].id).update(body='x' * 100)

        with patch.object(archive, 'FILE_TEXT_LIMIT', 100):
            archive_tables()

        self.assertEqual(list(ArchiveFile.objects.order_by('-max_date').values_list('rows', flat=True)), [2, 3])

    def test_counts_the_text_limit_in_bytes(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000})
        ApiRequest.objects.filter(id=self.old_requests[0].id).update(body='é' * 60)

        with patch.object(archive, 'FILE_TEXT_LIMIT', 100):
            archive_tables()

        self.assertEqual(list(ArchiveFile.objects.order_by('-max_date').values_list('rows', flat=True)), [2, 1])

    def test_writes_the_statistics_only_in_the_files_under_the_text_limit(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000})
        ApiRequest.objects.filter(id=self.old_requests[0].id).update(body='x' * 100)
        write_parquet = archive._write_parquet
        statistics = []

        def record_statistics(*args):
            statistics.append(args[3])
            return write_parquet(*args)

        with patch.object(archive, 'FILE_TEXT_LIMIT', 100), \
                patch('parquet_archive.archive._write_parquet', side_effect=record_statistics):
            archive_tables()

        self.assertEqual(statistics, [False, True])

    @override_settings(PARQUET_ARCHIVE_COLUMNS={'example.apirequest': {'exclude': ['duration', 'external_code']}})
    def test_long_columns_are_the_text_and_json_fields_even_through_a_relation(self):
        schema = {**API_REQUEST_CONFIG['schema'], 'headers': 'Json', 'customer__name': 'String'}
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'schema': schema})

        info = ArchivePolicy.objects.get().get_archive_info()

        self.assertEqual(archive._long_columns(info), ['body', 'headers'])

    @override_settings(
        PARQUET_ARCHIVE_COLUMNS={'example.apirequest': {'exclude': ['body', 'headers', 'duration', 'external_code']}}
    )
    def test_archives_the_table_without_long_columns(self):
        schema = {column: type_name for column, type_name in API_REQUEST_CONFIG['schema'].items() if column != 'body'}
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000, 'schema': schema})

        self.assertEqual(archive._long_columns(ArchivePolicy.objects.get().get_archive_info()), [])
        archive_tables()

        _, data_frame = self._read_parquets()
        self.assertEqual(data_frame['id'].to_list(), [str(request.id) for request in self.old_requests])
        self.assertEqual(ApiRequest.objects.count(), 1)

    @parameterized.expand([
        ('with_long_columns', []),
        ('without_long_columns', ['body']),
    ])
    def test_skips_the_rows_that_left_the_table_or_the_filter_after_the_cursor_read_them(self, _, exclude):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000})
        read_long_columns = archive._read_long_columns
        gone, now_recent, kept = self.old_requests

        def change_rows_first(*args):
            ApiRequest.objects.filter(id=gone.id).delete()
            ApiRequest.objects.filter(id=now_recent.id).update(requested_at=timezone.now())
            return read_long_columns(*args)

        columns = {'example.apirequest': {'exclude': ['headers', 'duration', 'external_code', *exclude]}}
        with self.settings(PARQUET_ARCHIVE_COLUMNS=columns), \
                patch('parquet_archive.archive._read_long_columns', side_effect=change_rows_first):
            archive_tables()

        _, data_frame = self._read_parquets()
        self.assertEqual(data_frame['id'].to_list(), [str(kept.id)])
        self.assertEqual(list(ArchiveFile.objects.values_list('rows', flat=True)), [1])
        self.assertEqual(
            sorted(ApiRequest.objects.values_list('id', flat=True)), sorted([now_recent.id, self.recent.id])
        )

    def test_does_not_write_a_file_when_every_row_left_the_table(self):
        with patch('parquet_archive.archive._read_long_columns', return_value=({}, [])):
            archive_tables()

        self.assertEqual(ArchiveFolder(ApiRequest).paths(), [])
        self.assertFalse(ArchiveFile.objects.exists())
        self.assertEqual(ApiRequest.objects.count(), 4)

    def test_registers_when_the_run_started_and_finished(self):
        write_parquet = archive._write_parquet

        with freeze_time('2026-12-01 10:00:00') as frozen:
            def slow_write(*args):
                frozen.tick(30)
                return write_parquet(*args)

            with patch('parquet_archive.archive._write_parquet', side_effect=slow_write):
                archive_tables()

        policy = ArchivePolicy.objects.get()
        self.assertEqual(policy.run_started_at, datetime(2026, 12, 1, 10, tzinfo=dt_timezone.utc))
        self.assertEqual(policy.run_finished_at, datetime(2026, 12, 1, 10, 1, tzinfo=dt_timezone.utc))

    def test_registers_the_run_only_in_its_policy(self):
        payment_policy = create_policy(Payment)

        archive_tables(model_names=['apirequest'])

        payment_policy.refresh_from_db()
        self.assertEqual((payment_policy.run_started_at, payment_policy.run_finished_at), (None, None))

    def test_failed_run_keeps_the_last_finish(self):
        last_finish = timezone.now() - timedelta(days=1)
        ArchivePolicy.objects.update(run_finished_at=last_finish)

        with patch('parquet_archive.archive._write_parquet', side_effect=ConnectionError('S3 unavailable')), \
                self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError):
            archive_tables()

        policy = ArchivePolicy.objects.get()
        self.assertGreater(policy.run_started_at, last_finish)
        self.assertEqual(policy.run_finished_at, last_finish)

    def test_policy_that_does_not_match_its_model_counts_as_a_run_that_did_not_finish(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'ordering': ['gone_at']})

        with self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError):
            archive_tables()

        policy = ArchivePolicy.objects.get()
        self.assertIsNotNone(policy.run_started_at)
        self.assertIsNone(policy.run_finished_at)

    def test_logs_the_start_and_the_end_and_the_progress_every_few_minutes(self):
        write_parquet = archive._write_parquet

        with freeze_time('2026-12-01 10:00:00') as frozen:
            def slow_write(*args):
                frozen.tick(timedelta(minutes=3))
                return write_parquet(*args)

            with patch('parquet_archive.archive._write_parquet', side_effect=slow_write), \
                    self.assertLogs('parquet_archive.archive', level='INFO') as logs:
                archive_tables()

        self.assertEqual([record.getMessage() for record in logs.records], [
            'Archive policy example.apirequest started.',
            'Archive policy example.apirequest: 3 rows in 2 files so far, in 0:06:00.',
            'Archive policy example.apirequest finished: 3 rows in 2 files, in 0:06:00.',
        ])

    def test_ignores_inactive_policy(self):
        ArchivePolicy.objects.update(active=False)

        archive_tables()

        self.assertEqual(ApiRequest.objects.count(), 4)

    def test_runs_only_the_given_tables(self):
        archive_tables(model_names=['other'])
        self.assertEqual(ApiRequest.objects.count(), 4)

        archive_tables(model_names=['apirequest'])
        self.assertEqual(ApiRequest.objects.count(), 1)

    def test_task_runs_the_archive(self):
        archive_tables_task.apply(kwargs={'model_names': ['apirequest']})

        self.assertEqual(ApiRequest.objects.count(), 1)
        self.assertEqual(archive_tables_task.name, 'parquet_archive.archive_tables')


class DeleteCommittedTest(ArchiveStorageMixin, TransactionTestCase):

    def test_file_is_kept_when_an_on_commit_hook_fails(self):
        def refuse():
            raise IntegrityError('refused by the hook')

        def delete_hook(**kwargs):
            transaction.on_commit(refuse)

        create_policy()
        ApiRequest.objects.create(requested_at=timezone.now() - relativedelta(months=6))
        post_delete.connect(delete_hook, sender=ApiRequest)
        self.addCleanup(post_delete.disconnect, delete_hook, sender=ApiRequest)

        with self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError):
            archive_tables()

        self.assertFalse(ApiRequest.objects.exists())
        self.assertEqual(ArchiveFolder(ApiRequest).load().collect().height, 1)

    def _archive_with_failed_commit(self, error, raised=ArchiveError):
        create_policy()
        ApiRequest.objects.create(requested_at=timezone.now() - relativedelta(months=6))
        commit = connection.commit
        errors = [error]

        def fail_once():
            if errors:
                raise errors.pop()
            commit()

        with patch.object(connection, 'commit', fail_once), \
                self.assertLogs('parquet_archive.archive', level='WARNING') as logs, self.assertRaises(raised):
            archive_tables()
        self.assertTrue(ApiRequest.objects.exists())
        return logs.output

    @parameterized.expand([
        ('connection_lost', OperationalError('server closed the connection unexpectedly')),
        ('refused', IntegrityError('violates foreign key constraint')),
    ])
    def test_file_is_kept_and_logged_when_the_commit_fails(self, _, error):
        logs = self._archive_with_failed_commit(error)

        path, = ArchiveFolder(ApiRequest).paths()
        self.assertIn(path, logs[0])

    def test_soft_time_limit_during_the_commit_stops_the_run(self):
        error = OperationalError('the connection is closed')
        error.__context__ = SoftTimeLimitExceeded()

        self._archive_with_failed_commit(error, raised=SoftTimeLimitExceeded)

    def test_soft_time_limit_during_the_removal_of_the_file_stops_the_run(self):
        create_policy()
        ApiRequest.objects.create(requested_at=timezone.now() - relativedelta(months=6))

        with patch.object(InMemoryStorage, 'save', side_effect=OSError('No space left on device')), \
                patch.object(InMemoryStorage, 'delete', side_effect=SoftTimeLimitExceeded), \
                self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(SoftTimeLimitExceeded):
            archive_tables()


class RelationsBlockingDeleteTest(ArchiveStorageMixin, TestCase):

    def _policy(self, model, date_field, schema):
        create_policy(model, config={
            'rows_per_file': 10,
            'filter': {'fields': [date_field], 'keep_for': 3, 'unit': 'months'},
            'ordering': [date_field],
            'schema': schema,
        })

    def test_cascade_and_many_to_many_stop_the_table(self):
        self._policy(Order, 'created_at', {'id': 'Int64', 'created_at': 'Datetime'})
        tag = Tag.objects.create(name='urgent')
        order = Order.objects.create(created_at=timezone.now() - relativedelta(months=6))
        order.tags.add(tag)
        Attachment.objects.create(order=order)

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        counts = (Order.objects.count(), Attachment.objects.count(), Order.tags.through.objects.count())
        self.assertEqual(counts, (1, 1, 1))
        self.assertEqual(ArchiveFolder(Order).paths(), [])
        self.assertIn('example.Attachment.order (CASCADE)', logs.output[0])
        self.assertIn('example.Tag (relation tags)', logs.output[0])

    def test_child_of_multi_table_inheritance_stops_the_parent_table(self):
        self._policy(Event, 'happened_at', {'id': 'Int64', 'happened_at': 'Datetime'})
        Delivery.objects.create(happened_at=timezone.now() - relativedelta(months=6), address='Rua A')

        with self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError) as raised:
            archive_tables()

        self.assertEqual((Event.objects.count(), Delivery.objects.count()), (1, 1))
        self.assertEqual(ArchiveFolder(Event).paths(), [])
        error = str(raised.exception.__cause__)
        self.assertIn('example.Delivery.event_ptr (CASCADE)', error)
        self.assertIn('on_delete', error)
        self.assertNotIn('again in the admin', error)

    def test_model_without_relations_is_archived(self):
        self._policy(Payment, 'paid_on', {'id': 'Int64', 'paid_on': 'Date', 'description': 'String'})
        Payment.objects.create(paid_on=date(2020, 1, 1))

        archive_tables()

        self.assertEqual(Payment.objects.count(), 0)
        self.assertEqual(len(ArchiveFolder(Payment).paths()), 1)


SAO_PAULO = ZoneInfo('America/Sao_Paulo')


class ChangedColumnsTest(SimpleTestCase):

    def _changed_columns(self, values, dtype):
        return archive._changed_columns(pl.DataFrame({'a': values}, schema={'a': dtype}), {'a': values})

    @parameterized.expand([
        ('aware_datetime', [datetime(2024, 1, 2, 10, 30, tzinfo=dt_timezone.utc)], pl.Datetime),
        ('datetime_in_another_time_zone', [datetime(2024, 1, 2, 10, 30, tzinfo=SAO_PAULO)], pl.Datetime),
        ('naive_datetime', [datetime(2024, 1, 2, 10, 30)], pl.Datetime),
        ('date_as_datetime', [date(2024, 1, 2)], pl.Datetime),
        ('midnight_as_date', [datetime(2024, 1, 2), datetime(2024, 1, 3, tzinfo=dt_timezone.utc)], pl.Date),
        ('nan', [float('nan'), 1.5, None], pl.Float64),
        ('only_nulls', [None, None], pl.Decimal(14, 2)),
        ('json_text', ['{"sent_at": "2024-01-02"}'], pl.String),
        ('uuid_text', [str(uuid4())], pl.String),
        ('duration', [timedelta(days=1, microseconds=3), None], pl.Duration(time_unit='us')),
        ('boolean', [True, False, None], pl.Boolean),
        ('integer_as_float', [3, 2 ** 53], pl.Float64),
        ('decimal_with_trailing_zeros', [Decimal('1.10'), Decimal('1.1'), Decimal('1')], pl.Decimal(14, 2)),
        ('decimal_at_the_limit', [Decimal('99.99'), Decimal('-99.99')], pl.Decimal(4, 2)),
        ('wider_decimal', [Decimal('1.23')], pl.Decimal(18, 4)),
        ('decimal_as_float', [Decimal('0.1'), Decimal('1.5')], pl.Float64),
        ('float_as_decimal', [0.1], pl.Decimal(14, 2)),
        ('decimal_nan_as_float', [Decimal('NaN'), Decimal('1.5')], pl.Float64),
    ])
    def test_values_kept(self, _, values, dtype):
        self.assertEqual(self._changed_columns(values, dtype), [])

    @parameterized.expand([
        ('more_decimal_places', [Decimal('1.20'), Decimal('1.205')], pl.Decimal(14, 2)),
        ('datetime_as_date', [datetime(2024, 1, 2, 10, 30)], pl.Date),
        ('midnight_of_another_time_zone_as_date', [datetime(2024, 1, 2, tzinfo=SAO_PAULO)], pl.Date),
        ('integer_beyond_the_float_digits', [2 ** 53 + 1], pl.Float64),
        ('decimal_beyond_the_float_digits', [Decimal('0.12345678901234567890')], pl.Float64),
        ('rounded_float', [1.239], pl.Decimal(14, 2)),
        ('integer_as_duration', [5], pl.Duration(time_unit='us')),
    ])
    def test_values_changed(self, _, values, dtype):
        self.assertEqual(len(self._changed_columns(values, dtype)), 1)

    @parameterized.expand([
        ('text_as_integer', ['123'], pl.Int64),
        ('decimal_as_integer', [Decimal('5')], pl.Int64),
        ('float_as_integer', [5.0], pl.Int64),
        ('integer_beyond_int64', [2 ** 63], pl.Int64),
        ('integer_as_text', [5], pl.String),
        ('float_as_text', [1.5], pl.String),
        ('decimal_as_text', [Decimal('1')], pl.String),
        ('date_as_text', [date(2024, 1, 2)], pl.String),
        ('datetime_as_text', [datetime(2024, 1, 2, 10, 30)], pl.String),
        ('duration_as_text', [timedelta(days=1)], pl.String),
        ('dict_as_text', [{'a': 1}], pl.String),
        ('boolean_as_text', [True], pl.String),
        ('text_as_boolean', ['t'], pl.Boolean),
        ('integer_as_boolean', [1], pl.Boolean),
        ('float_as_boolean', [0.0], pl.Boolean),
        ('decimal_as_boolean', [Decimal('1')], pl.Boolean),
    ])
    def test_polars_refuses_a_value_of_another_type_in_the_columns_not_compared(self, _, values, dtype):
        self.assertIn(dtype, archive.UNCHANGED_TYPES)
        with self.assertRaises(TypeError):
            pl.DataFrame({'a': values}, schema={'a': dtype})

    @parameterized.expand(['NaN', 'Infinity', '-Infinity'])
    def test_decimal_that_polars_panics_on_is_refused_before(self, value):
        with self.assertRaisesMessage(ArchiveError, 'The values of a have a decimal NaN or infinity'):
            archive._data_frame({'a': [Decimal('1'), Decimal(value)]}, {'a': pl.Decimal(14, 2)})

    def test_changed_column_with_the_types(self):
        columns = {'a': [Decimal('1.234')], 'b': ['x'], 'c': [datetime(2024, 1, 2, 10, 30)]}
        data_frame = pl.DataFrame(columns, schema={'a': pl.Decimal(14, 2), 'b': pl.String, 'c': pl.Date})

        changed = archive._changed_columns(data_frame, columns)

        self.assertEqual(
            changed, ['a (Decimal written as Decimal(precision=14, scale=2))', 'c (datetime written as Date)']
        )


class IndexFilesTest(ArchiveStorageMixin, TestCase):

    def setUp(self):
        super().setUp()
        self.policy = create_policy()
        now = timezone.now()
        self.old_requests = [
            ApiRequest.objects.create(requested_at=now - relativedelta(months=months)) for months in (4, 5, 6)
        ]
        archive_tables()
        self.registered = self._registered()

    def _registered(self):
        return sorted(ArchiveFile.objects.values_list('path', 'rows', 'field', 'min_date', 'max_date'))

    def test_registers_the_files_written_before_the_index(self):
        ArchiveFile.objects.all().delete()

        index_files()

        self.assertEqual(self._registered(), self.registered)
        self.policy.refresh_from_db()
        self.assertIsNotNone(self.policy.indexed_at)

    def test_removes_the_files_no_longer_in_the_storage(self):
        ArchiveFile.objects.create(content_type=self.policy.content_type, path='gone.parquet', rows=1)

        index_files()

        self.assertEqual(self._registered(), self.registered)

    def test_indexes_and_removes_more_files_than_a_batch(self):
        ArchiveFile.objects.all().delete()
        for index in range(3):
            save_parquet(f'20250101T00000{index}_x.parquet', {
                'id': ['x'], 'requested_at': [datetime(2025, 1, 1, tzinfo=dt_timezone.utc)]
            })
        ArchiveFile.objects.bulk_create(
            ArchiveFile(content_type=self.policy.content_type, path=f'gone_{index}.parquet', rows=1)
            for index in range(5)
        )

        with patch.object(archive, 'INDEX_BATCH_SIZE', 2):
            index_files()

        self.assertEqual(
            sorted(ArchiveFile.objects.values_list('path', flat=True)), sorted(ArchiveFolder(ApiRequest).paths())
        )
        self.assertEqual(ArchiveFile.objects.count(), 5)

    def test_keeps_the_index_of_the_other_tables(self):
        ArchiveFile.objects.create(
            content_type=ContentType.objects.get_for_model(Payment), path='payment.parquet', rows=1
        )

        index_files()

        self.assertTrue(ArchiveFile.objects.filter(path='payment.parquet').exists())

    def test_keeps_what_was_saved_while_it_listed_the_storage(self):
        paths = ArchiveFolder.paths

        def save_after_listing(folder):
            listed = paths(folder)
            ArchiveFile.objects.create(content_type=self.policy.content_type, path='new.parquet', rows=1)
            ArchivePolicy.objects.update(active=False)
            return listed

        with patch.object(ArchiveFolder, 'paths', save_after_listing):
            index_files()

        self.assertTrue(ArchiveFile.objects.filter(path='new.parquet').exists())
        self.assertFalse(ArchivePolicy.objects.get().active)

    def test_reads_again_the_files_indexed_by_another_field(self):
        ArchiveFile.objects.update(field='status_code', min_date=None, max_date=None)

        index_files()

        self.assertEqual(self._registered(), self.registered)

    def test_also_indexes_the_daily_folders_of_older_versions(self):
        requested_at = datetime(2025, 1, 10, 12, tzinfo=dt_timezone.utc)
        save_parquet('requested_at=2025-01-10/20250410T000000_x.parquet', {
            'id': ['x'], 'requested_at': [requested_at]
        })

        index_files()

        self.assertIn(
            ('requested_at=2025-01-10/20250410T000000_x.parquet', 1, 'requested_at', requested_at, requested_at),
            self._registered()
        )

    def test_file_without_the_index_field_is_registered_without_range(self):
        save_parquet('20250101T000000_old.parquet', {'id': ['x', 'y']})

        index_files()

        self.assertIn(('20250101T000000_old.parquet', 2, 'requested_at', None, None), self._registered())

    def test_datetime_without_time_zone_is_utc(self):
        save_parquet('20250101T000000_naive.parquet', {'id': ['x'], 'requested_at': [datetime(2025, 1, 10, 12)]})

        index_files()

        requested_at = datetime(2025, 1, 10, 12, tzinfo=dt_timezone.utc)
        self.assertIn(
            ('20250101T000000_naive.parquet', 1, 'requested_at', requested_at, requested_at), self._registered()
        )

    def test_reads_the_files_with_other_column_types_in_the_same_batch(self):
        save_parquet('20250101T000000_naive.parquet', {
            'id': ['x'], 'requested_at': [datetime(2025, 1, 10, 12)], 'status_code': ['abc']
        })
        ArchiveFile.objects.all().delete()

        with patch.object(archive, '_read_file_stats', wraps=archive._read_file_stats) as read_file_stats:
            index_files()

        self.assertEqual(read_file_stats.call_count, 1)
        self.assertEqual(len(self._registered()), len(self.registered) + 1)

    def test_skips_and_logs_the_file_that_cannot_be_read(self):
        get_storage().save('apirequest/20250101T000000_broken.parquet', ContentFile(b'not a parquet file'))
        ArchiveFile.objects.all().delete()

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs:
            index_files()

        self.assertEqual(self._registered(), self.registered)
        self.assertIn('apirequest/20250101T000000_broken.parquet could not be indexed', logs.output[0])

    def test_file_of_another_field_that_cannot_be_read_does_not_queue_the_indexing_on_every_page(self):
        path = ArchiveFile.objects.values_list('path', flat=True)[0]
        ArchiveFile.objects.filter(path=path).update(field='other')
        self.assertTrue(self.policy.claim_indexing())

        with patch.object(archive, '_read_file_stats', side_effect=OSError('S3 unavailable')), \
                self.assertLogs('parquet_archive.archive', level='ERROR'):
            index_files()

        self.assertFalse(self.policy.claim_indexing())

        index_files()

        self.assertEqual(self._registered(), self.registered)
        self.assertTrue(self.policy.claim_indexing())

    def test_policy_that_fails_does_not_stop_the_others(self):
        payment_policy = create_policy(Payment, config=PAYMENT_CONFIG)
        index_policy_files = archive._index_policy_files

        def fail_on_the_requests(policy):
            if policy.pk == self.policy.pk:
                raise ConnectionError('S3 unavailable')
            index_policy_files(policy)

        with patch('parquet_archive.archive._index_policy_files', side_effect=fail_on_the_requests), \
                self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError) as raised:
            index_files()

        payment_policy.refresh_from_db()
        self.assertIsNotNone(payment_policy.indexed_at)
        self.assertEqual(str(raised.exception), 'Archive policies that failed: example.apirequest.')

    def test_indexing_that_reads_no_file_fails_and_keeps_the_index(self):
        index_files()
        ArchivePolicy.objects.update(indexed_at=None)
        ArchiveFile.objects.update(field='other')

        with patch.object(ArchiveFolder, '_read_file', side_effect=OSError('S3 unavailable')), \
                self.assertLogs('parquet_archive.archive', level='ERROR'), self.assertRaises(ArchiveError):
            index_files()

        self.assertTrue(ArchiveFile.objects.exists())
        self.assertIsNone(ArchivePolicy.objects.get().indexed_at)

    def test_soft_time_limit_stops_the_indexing_before_the_next_tables(self):
        create_policy(Payment, config=PAYMENT_CONFIG)

        with patch.object(ArchiveFolder, 'paths', side_effect=SoftTimeLimitExceeded), \
                self.assertRaises(SoftTimeLimitExceeded):
            index_files()

        self.assertFalse(ArchivePolicy.objects.filter(indexed_at__isnull=False).exists())

    def test_skips_the_policy_whose_model_is_no_longer_in_the_project(self):
        ArchiveFile.objects.all().delete()
        gone = ContentType.objects.create(app_label='example', model='gone')
        ArchivePolicy.objects.create(content_type=gone, config=API_REQUEST_CONFIG)

        with self.assertLogs('parquet_archive.archive', level='WARNING') as logs:
            index_files()

        self.assertEqual(self._registered(), self.registered)
        self.assertIn('example.gone was not indexed', logs.output[0])

    def test_indexes_only_the_given_tables(self):
        ArchiveFile.objects.all().delete()

        index_files(model_names=['other'])
        self.assertEqual(self._registered(), [])

        index_files_task.apply(kwargs={'model_names': ['apirequest']})
        self.assertEqual(self._registered(), self.registered)
        self.assertEqual(index_files_task.name, 'parquet_archive.index_files')
