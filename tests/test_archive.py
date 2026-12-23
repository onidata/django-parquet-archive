import io
import json
import posixpath
from datetime import date, datetime, timedelta, timezone as dt_timezone
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

import polars as pl
from celery.exceptions import SoftTimeLimitExceeded

from dateutil.relativedelta import relativedelta
from freezegun import freeze_time

from django.contrib.contenttypes.models import ContentType
from django.core.files.base import ContentFile
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from parquet_archive import archive
from parquet_archive.archive import ArchiveError, archive_tables, index_files
from parquet_archive.conf import get_storage
from parquet_archive.models import ArchiveFile, ArchivePolicy
from parquet_archive.query import ArchiveFolder
from parquet_archive.schema import TIMESTAMPED_FILE_REGEX
from parquet_archive.tasks import archive_tables_task, index_files_task
from tests.base import API_REQUEST_CONFIG, ArchiveStorageMixin, create_policy
from tests.example.models import ApiRequest, Customer, Payment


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
        gone = ContentType.objects.create(app_label='example', model='gone')
        ArchivePolicy.objects.create(content_type=gone, config=API_REQUEST_CONFIG)

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs, \
                self.assertRaises(ArchiveError) as raised:
            archive_tables()

        self.assertEqual(list(ApiRequest.objects.all()), [self.recent])
        self.assertEqual(str(raised.exception), 'Archive policies that failed: example.gone.')
        self.assertIn('Archive policy example.gone could not be archived.', logs.output[0])

    def test_type_changed_in_the_model_stops_the_table_until_the_policy_is_saved(self):
        policy = ArchivePolicy.objects.get()
        policy.config['schema']['amount'] = 'Decimal(4,1)'
        policy.save()

        with self.assertLogs('parquet_archive.archive', level='ERROR') as logs, self.assertRaises(ArchiveError):
            archive_tables()

        policy.refresh_from_db()
        self.assertEqual(ApiRequest.objects.count(), 4)
        self.assertEqual(policy.config['schema']['amount'], 'Decimal(4,1)')
        self.assertIn('amount is saved as Decimal(4,1) but the field is now Decimal(14,2)', logs.output[0])

    def test_soft_time_limit_stops_the_run_before_the_next_tables(self):
        create_policy(Payment, config={
            'rows_per_file': 1,
            'filter': {'fields': ['paid_on'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-paid_on'],
            'schema': {'id': 'Int64', 'paid_on': 'Date'},
        })
        Payment.objects.create(paid_on=date(2020, 1, 1))

        with patch('parquet_archive.archive._write_parquet', side_effect=SoftTimeLimitExceeded), \
                self.assertRaises(SoftTimeLimitExceeded):
            archive_tables()

        self.assertEqual((ApiRequest.objects.count(), Payment.objects.count()), (4, 1))

    def test_policy_whose_filter_field_left_the_model_is_not_archived(self):
        policy = ArchivePolicy.objects.get()
        policy.config['filter']['fields'] = ['requested_at', 'gone_at']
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

        # NOTE: The rows of the first file were already deleted, those of the second are still in the database
        self.assertEqual(ApiRequest.objects.count(), 2)

        archive_tables()

        files, data_frame = self._read_parquets()
        self.assertEqual(len(files), 2)
        self.assertEqual(sorted(ArchiveFile.objects.values_list('path', flat=True)), sorted(files))
        self.assertEqual(sorted(data_frame['id'].to_list()), sorted(str(request.id) for request in self.old_requests))
        self.assertEqual(list(ApiRequest.objects.values_list('id', flat=True)), [self.recent.id])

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
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'schema': schema})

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
        # NOTE: The newest has the largest id, so the order of the policy is the reverse of the order of the pks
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
        # NOTE: The only mention of the column is the one inside the expression of its size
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

    def test_long_columns_are_the_text_and_json_fields_even_through_a_relation(self):
        schema = {**API_REQUEST_CONFIG['schema'], 'headers': 'Json', 'customer__name': 'String'}
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'schema': schema})

        info = ArchivePolicy.objects.get().get_archive_info()

        self.assertEqual(archive._long_columns(info), ['body', 'headers'])

    def test_archives_the_table_without_long_columns(self):
        schema = {column: type_name for column, type_name in API_REQUEST_CONFIG['schema'].items() if column != 'body'}
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000, 'schema': schema})

        self.assertEqual(archive._long_columns(ArchivePolicy.objects.get().get_archive_info()), [])
        archive_tables()

        _, data_frame = self._read_parquets()
        self.assertEqual(data_frame['id'].to_list(), [str(request.id) for request in self.old_requests])
        self.assertEqual(ApiRequest.objects.count(), 1)

    def test_skips_the_rows_that_left_the_table_or_the_filter_after_the_cursor_read_them(self):
        ArchivePolicy.objects.update(config={**API_REQUEST_CONFIG, 'rows_per_file': 3000})
        read_long_columns = archive._read_long_columns
        gone, now_recent, kept = self.old_requests

        def change_rows_first(*args):
            ApiRequest.objects.filter(id=gone.id).delete()
            ApiRequest.objects.filter(id=now_recent.id).update(requested_at=timezone.now())
            return read_long_columns(*args)

        with patch('parquet_archive.archive._read_long_columns', side_effect=change_rows_first):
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

    def _save_parquet(self, name, columns):
        file = io.BytesIO()
        pl.DataFrame(columns).write_parquet(file)
        get_storage().save(f'apirequest/{name}', ContentFile(file.getvalue()))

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

    def test_reads_again_the_files_indexed_by_another_field(self):
        ArchiveFile.objects.update(field='status_code', min_date=None, max_date=None)

        index_files()

        self.assertEqual(self._registered(), self.registered)

    def test_also_indexes_the_daily_folders_of_older_versions(self):
        requested_at = datetime(2025, 1, 10, 12, tzinfo=dt_timezone.utc)
        self._save_parquet('requested_at=2025-01-10/20250410T000000_x.parquet', {
            'id': ['x'], 'requested_at': [requested_at]
        })

        index_files()

        self.assertIn(
            ('requested_at=2025-01-10/20250410T000000_x.parquet', 1, 'requested_at', requested_at, requested_at),
            self._registered()
        )

    def test_file_without_the_index_field_is_registered_without_range(self):
        self._save_parquet('20250101T000000_old.parquet', {'id': ['x', 'y']})

        index_files()

        self.assertIn(('20250101T000000_old.parquet', 2, 'requested_at', None, None), self._registered())

    def test_datetime_without_time_zone_is_utc(self):
        self._save_parquet('20250101T000000_naive.parquet', {'id': ['x'], 'requested_at': [datetime(2025, 1, 10, 12)]})

        index_files()

        requested_at = datetime(2025, 1, 10, 12, tzinfo=dt_timezone.utc)
        self.assertIn(
            ('20250101T000000_naive.parquet', 1, 'requested_at', requested_at, requested_at), self._registered()
        )

    def test_reads_the_files_with_other_column_types_in_the_same_batch(self):
        self._save_parquet('20250101T000000_naive.parquet', {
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

    def test_policy_that_fails_does_not_stop_the_others(self):
        payment_policy = create_policy(Payment, config={
            'rows_per_file': 1,
            'filter': {'fields': ['paid_on'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-paid_on'],
            'schema': {'id': 'Int64', 'paid_on': 'Date'},
        })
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

    def test_soft_time_limit_stops_the_indexing_before_the_next_tables(self):
        create_policy(Payment, config={
            'rows_per_file': 1,
            'filter': {'fields': ['paid_on'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-paid_on'],
            'schema': {'id': 'Int64', 'paid_on': 'Date'},
        })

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
