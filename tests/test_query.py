import json
import posixpath
import tempfile
from datetime import date, datetime, timedelta, timezone as dt_timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import call, patch
from uuid import uuid4
from zoneinfo import ZoneInfo

import polars as pl

from dateutil.relativedelta import relativedelta
from parameterized import parameterized

from django.core.files.base import ContentFile
from django.db import models
from django.test import SimpleTestCase, TestCase, override_settings
from django.test.utils import isolate_apps
from django.utils import timezone

from parquet_archive.archive import archive_tables, index_files
from parquet_archive.conf import get_storage
from parquet_archive.models import ArchiveFile
from parquet_archive.query import (
    EXTRA_COLUMNS, FILE_COLUMN, RAW_VALUES, ArchiveFolder, ArchiveQuery, FileGroup, IndexedQuery, UnsupportedLookup,
    _days, _project_datetime, _s3_storage_options, file_groups, period_bounds
)
from parquet_archive.schema import start_of_day
from tests.base import (
    API_REQUEST_CONFIG, SAVED_COLUMNS, ArchivedRequestsMixin, ArchiveStorageMixin, create_policy, save_parquet
)
from tests.example.models import ApiRequest, Customer


class ProjectDatetimeTest(SimpleTestCase):

    @parameterized.expand([
        ('naive', True, datetime(2026, 1, 1, 22), '2026-01-02 01:00:00+00:00'),
        ('aware', True, datetime(2026, 1, 1, 22, tzinfo=ZoneInfo('America/Sao_Paulo')), '2026-01-02 01:00:00+00:00'),
        ('naive_without_support', False, datetime(2026, 1, 1, 22), '2026-01-01 22:00:00'),
        ('aware_without_support', False, datetime(2026, 1, 2, 1, tzinfo=dt_timezone.utc), '2026-01-01 22:00:00'),
    ])
    def test_datetime_of_a_lookup_is_like_the_columns(self, _, use_tz, value, expected):
        with self.settings(USE_TZ=use_tz):
            self.assertEqual(str(_project_datetime(value)), expected)

    @parameterized.expand([
        ('utc', True, 'UTC', date(2026, 1, 1)),
        ('without_time_zone', True, None, date(2026, 1, 1)),
        ('without_support', False, None, date(2026, 1, 2)),
    ])
    def test_day_of_a_column_is_in_the_project_time_zone(self, _, use_tz, time_zone, expected):
        datetimes = pl.Series([datetime(2026, 1, 2, 1)]).dt.replace_time_zone(time_zone)

        with self.settings(USE_TZ=use_tz):
            self.assertEqual(_days(datetimes).to_list(), [expected])


class ArchiveQueryTest(ArchivedRequestsMixin, TestCase):

    def test_count_and_iteration_return_model_instances(self):
        query = ArchiveQuery(ApiRequest)

        rows = {row.id: row for row in query}

        self.assertEqual(query.count(), 3)
        self.assertEqual(set(rows), {request.id for request in self.old_requests})
        for request in self.old_requests:
            with self.subTest(id=request.id):
                self.assertIsInstance(rows[request.id], ApiRequest)
                self.assertEqual(rows[request.id].requested_at, request.requested_at)
                self.assertEqual(rows[request.id].status_code, request.status_code)
                self.assertEqual(rows[request.id].customer_id, request.customer_id)

    def test_also_reads_files_written_straight_into_the_model_folder(self):
        old = uuid4()
        save_parquet(f'{uuid4()}.parquet', {'id': [str(old)], 'status_code': [404], 'success': [False]})

        rows = {row.id: row for row in ArchiveQuery(ApiRequest)}

        self.assertEqual(set(rows), {old, *(request.id for request in self.old_requests)})
        self.assertEqual(rows[old].status_code, 404)

    def test_fields_outside_the_archive_stay_empty_instead_of_the_model_default(self):
        row = ArchiveQuery(ApiRequest)[0]

        self.assertIsNone(row.headers)
        self.assertIsNone(row.external_code)

    @parameterized.expand([
        ('exact', {'method__exact': ['post']}, 2),
        ('values_with_or', {'method__exact': ['post', 'get']}, 3),
        ('lookups_with_and', {'method__exact': ['post'], 'status_code__exact': ['200']}, 1),
        ('gte', {'status_code__gte': ['400']}, 1),
        ('isnull', {'status_code__isnull': [True]}, 1),
        ('in', {'method__in': [['get', 'put']]}, 1),
        ('in_of_a_multi_select_filter', {'method__in': ['get', 'put']}, 1),
        ('in_of_a_set', {'method__in': {'get', 'put'}}, 1),
        ('icontains', {'url__icontains': ['BETA']}, 2),
        ('iexact', {'method__iexact': ['POST']}, 2),
        ('contains', {'url__contains': ['beta']}, 2),
        ('contains_is_case_sensitive', {'url__contains': ['BETA']}, 0),
        ('startswith', {'url__startswith': ['https://api.alpha']}, 1),
        ('istartswith', {'url__istartswith': ['HTTPS://API.BETA']}, 2),
        ('endswith', {'url__endswith': ['/orders']}, 2),
        ('iendswith', {'url__iendswith': ['/BOOKINGS']}, 1),
        ('pk', {'pk': ['00000000-0000-0000-0000-000000000000']}, 0),
    ])
    def test_applies_admin_lookups(self, _, params, count):
        self.assertEqual(ArchiveQuery(ApiRequest).apply_lookups(params).count(), count)

    def test_filters_fk_by_the_attname_column(self):
        query = ArchiveQuery(ApiRequest)

        self.assertEqual(query.apply_lookups({'customer__id__exact': [str(self.customer.id)]}).count(), 1)
        self.assertEqual(query.apply_lookups({'customer__isnull': [True]}).count(), 2)

    def test_filters_date_with_text_value_from_date_field_list_filter(self):
        limit = timezone.localtime(timezone.now() - relativedelta(months=4, days=15))

        query = ArchiveQuery(ApiRequest).apply_lookups({'requested_at__lt': [str(limit)]})

        self.assertEqual(query.count(), 2)

    @parameterized.expand([
        ('headers__exact',), ('duration__isnull',), ('missing_field',), ('customer__name__exact',),
    ])
    def test_lookup_outside_the_archive_columns_raises_error(self, lookup):
        with self.assertRaises(UnsupportedLookup):
            ArchiveQuery(ApiRequest).apply_lookups({lookup: ['1']})

    def test_date_without_time_zone_is_in_the_project_time_zone(self):
        request = self.old_requests[1]
        text = timezone.localtime(request.requested_at).replace(tzinfo=None).isoformat()

        query = ArchiveQuery(ApiRequest).apply_lookups({'requested_at__exact': [text]})

        self.assertEqual([row.id for row in query], [request.id])

    def test_largest_decimal_that_polars_compares(self):
        query = ArchiveQuery(ApiRequest).apply_lookups({'amount__lt': [f'{"9" * 36}.99']})

        self.assertEqual(query.count(), 1)

    @parameterized.expand([
        ('integer', 'status_code__exact', '9' * 39),
        ('decimal', 'amount__exact', '9' * 39),
        ('decimal_places', 'amount__exact', '1E-39'),
        ('exponent', 'amount__exact', '1E+39'),
    ])
    def test_number_larger_than_polars_compares_is_an_invalid_value(self, _, lookup, value):
        with self.assertRaises(ValueError):
            ArchiveQuery(ApiRequest).apply_lookups({lookup: [value]})

    def test_search_combines_terms_and_ignores_fields_outside_the_archive(self):
        query, ignored = ArchiveQuery(ApiRequest).search(
            ('headers', 'body', 'url', 'customer__name'), 'beta timeout'
        )

        self.assertEqual([row.id for row in query], [self.old_requests[1].id])
        self.assertEqual(ignored, ['headers', 'customer__name'])

    @parameterized.expand([
        ('istartswith', '^url', 'HTTPS://API.BETA', 2),
        ('iexact', '=method', 'POST', 2),
        ('icontains', '@body', 'TIMEOUT', 1),
    ])
    def test_search_with_search_fields_prefixes(self, _, search_field, term, count):
        query, ignored = ArchiveQuery(ApiRequest).search((search_field,), term)

        self.assertEqual(query.count(), count)
        self.assertEqual(ignored, [])

    @parameterized.expand([('500', 1), ('beta', 2), ('beta 500', 1), ('nowhere', 0)])
    def test_search_term_that_a_field_does_not_convert_matches_no_row_by_it(self, term, count):
        query, ignored = ArchiveQuery(ApiRequest).search(('status_code__exact', 'url'), term)

        self.assertEqual((query.count(), ignored), (count, []))

    @parameterized.expand([('"alpha.example"', 1), ('"alpha example"', 0), ('alpha example', 1), ('', 3)])
    def test_search_takes_a_quoted_term_whole(self, term, count):
        query, _ignored = ArchiveQuery(ApiRequest).search(('url',), term)

        self.assertEqual(query.count(), count)

    def test_search_only_by_fields_outside_the_archive_matches_no_row(self):
        query, ignored = ArchiveQuery(ApiRequest).search(('headers', 'customer__name'), 'beta')

        self.assertEqual((query.count(), ignored), (0, ['headers', 'customer__name']))

    @parameterized.expand([
        ('text_values', {'status_code__in': [['200', '500']]}, 2),
        ('one_value', {'status_code__in': [['200']]}, 1),
        ('without_values', {'status_code__in': []}, 3),
        ('fk', {'customer__pk__exact': ['0']}, 0),
    ])
    def test_filters_with_the_values_of_the_url(self, _, lookups, count):
        self.assertEqual(ArchiveQuery(ApiRequest).apply_lookups(lookups).count(), count)

    def test_sort_ignores_expressions_and_relations(self):
        query = ArchiveQuery(ApiRequest)

        by_date = [row.id for row in query.sort([models.F('url').desc(), 'customer__name', 'requested_at'])]

        self.assertEqual(by_date, [request.id for request in self.old_requests])
        self.assertEqual(query.sort(['customer__name']).count(), 3)

    def test_sorts_like_postgres(self):
        query = ArchiveQuery(ApiRequest)

        by_date = [row.id for row in query.sort(['-requested_at'])]
        by_status_code = [row.status_code for row in query.sort(['status_code'])]

        self.assertEqual(by_date, [request.id for request in reversed(self.old_requests)])
        self.assertEqual(by_status_code, [200, 500, None])

    def test_slicing_paginates_the_rows(self):
        query = ArchiveQuery(ApiRequest).sort(['requested_at'])

        self.assertEqual([row.id for row in query[1:3]], [self.old_requests[1].id, self.old_requests[2].id])
        self.assertEqual(query[0].id, self.old_requests[0].id)
        self.assertEqual((query[0].url, query[0].amount), (self.old_requests[0].url, self.old_requests[0].amount))

    def test_without_files_in_the_archive_returns_empty_query(self):
        query = ArchiveQuery(Customer).apply_lookups({'name__exact': ['Alice']})

        self.assertEqual(query.count(), 0)
        self.assertEqual(list(query), [])


@override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
class JsonDurationQueryTest(ArchiveStorageMixin, TestCase):

    def setUp(self):
        super().setUp()
        create_policy(config={
            **API_REQUEST_CONFIG,
            'schema': {**API_REQUEST_CONFIG['schema'], 'headers': 'Json', 'duration': 'Duration'},
        })
        self.request = ApiRequest.objects.create(
            requested_at=timezone.now() - relativedelta(months=6),
            headers={'Authorization': 'Bearer abc'},
            duration=timedelta(seconds=2),
        )
        ApiRequest.objects.create(requested_at=timezone.now() - relativedelta(months=5))
        archive_tables()

    def test_returns_json_as_dict_and_duration_as_timedelta(self):
        row = ArchiveQuery(ApiRequest).apply_lookups({'pk': [str(self.request.id)]})[0]

        self.assertEqual(row.headers, {'Authorization': 'Bearer abc'})
        self.assertEqual(row.duration, timedelta(seconds=2))

    def test_searches_json_and_filters_duration(self):
        query = ArchiveQuery(ApiRequest)

        found, ignored = query.search(('headers',), 'bearer')

        self.assertEqual([row.id for row in found], [self.request.id])
        self.assertEqual(ignored, [])
        self.assertEqual(query.apply_lookups({'duration__gte': ['00:00:01']}).count(), 1)
        self.assertEqual(query.search(('duration', 'headers'), 'bearer')[1], ['duration'])

    def test_json_is_read_with_the_decoder_of_the_field(self):
        class Upper(json.JSONDecoder):
            def decode(self, text):
                return {key.upper(): value for key, value in super().decode(text).items()}

        with patch.object(ApiRequest._meta.get_field('headers'), 'decoder', Upper):
            row = ArchiveQuery(ApiRequest).apply_lookups({'pk': [str(self.request.id)]})[0]

        self.assertEqual(row.headers, {'AUTHORIZATION': 'Bearer abc'})


class ForeignKeyToFieldTest(SimpleTestCase):

    @isolate_apps('tests.example')
    def test_pk_of_a_foreign_key_to_another_field_is_not_its_column(self):
        class Country(models.Model):
            code = models.CharField(max_length=2, unique=True)

            class Meta:
                app_label = 'example'

        class City(models.Model):
            country = models.ForeignKey(Country, on_delete=models.CASCADE, to_field='code')

            class Meta:
                app_label = 'example'

        frame = pl.LazyFrame({'id': [1, 2], 'country_id': ['br', 'pt']})
        query = ArchiveQuery(City, ArchiveFolder(City), frame)

        self.assertEqual(query.apply_lookups({'country__code__exact': ['br']}).count(), 1)
        with self.assertRaises(UnsupportedLookup):
            query.apply_lookups({'country__pk__exact': ['1']})


class GeneratedFieldTest(SimpleTestCase):

    @isolate_apps('tests.example')
    def test_values_are_converted_like_the_output_field(self):
        class Product(models.Model):
            details = models.GeneratedField(
                expression=models.F('data'), output_field=models.JSONField(), db_persist=True
            )
            total = models.GeneratedField(
                expression=models.F('price') * 2, output_field=models.IntegerField(), db_persist=True
            )

            class Meta:
                app_label = 'example'

        frame = pl.LazyFrame({'id': [1, 2], 'details': ['{"a": 1}', '{"a": 2}'], 'total': [10, 20]})
        query = ArchiveQuery(Product, ArchiveFolder(Product), frame)

        row, = query.apply_lookups({'total__gte': ['15']})
        self.assertEqual((row.pk, row.details, row.total), (2, {'a': 2}, 20))


class FakeS3Storage:
    bucket_name = 'bucket'
    location = 'prefix'
    access_key = 'key'
    secret_key = 'secret'
    security_token = None
    endpoint_url = 'http://minio:9000'
    region_name = 'sa-east-1'
    FOLDERS = {
        'apirequest': (['requested_at=2026-01-01', 'requested_at=2025-01-01'], ['b.parquet', 'readme.txt']),
        'apirequest/requested_at=2026-01-01': ([], ['20260101T000000_a.parquet']),
        'apirequest/requested_at=2025-01-01': ([], ['20260926T000000_c.parquet']),
    }

    def listdir(self, folder):
        return self.FOLDERS[folder]


def scanned_file(source, **kwargs):
    return pl.LazyFrame({'id': [str(uuid4())], FILE_COLUMN: [source]})


@patch('parquet_archive.query.pl.scan_parquet', side_effect=scanned_file)
@patch('parquet_archive.query.get_storage', FakeS3Storage)
@patch('parquet_archive.query.S3Boto3Storage', FakeS3Storage)
class ArchiveFolderS3Test(TestCase):

    def test_s3_options_come_from_the_storage(self, scan_parquet):
        self.assertEqual(_s3_storage_options(FakeS3Storage()), {
            'aws_access_key_id': 'key',
            'aws_secret_access_key': 'secret',
            'aws_region': 'sa-east-1',
            'aws_endpoint_url': 'http://minio:9000',
            'aws_allow_http': 'true',
        })

    @patch.object(FakeS3Storage, 'region_name', None)
    def test_s3_options_leave_the_region_to_polars_when_the_storage_has_none(self, scan_parquet):
        self.assertNotIn('aws_region', _s3_storage_options(FakeS3Storage()))

    def test_reads_each_parquet_of_the_folder_and_subfolders_straight_from_the_bucket(self, scan_parquet):
        frame = ArchiveFolder(ApiRequest).load().collect()

        sources = [
            's3://bucket/prefix/apirequest/requested_at=2025-01-01/20260926T000000_c.parquet',
            's3://bucket/prefix/apirequest/requested_at=2026-01-01/20260101T000000_a.parquet',
            's3://bucket/prefix/apirequest/b.parquet',
        ]
        self.assertEqual(scan_parquet.call_args_list, [
            call(source, storage_options=_s3_storage_options(FakeS3Storage()), include_file_paths=FILE_COLUMN)
            for source in sources
        ])
        self.assertEqual(frame[FILE_COLUMN].to_list(), sources)

    def test_reads_with_the_columns_of_the_given_schema(self, scan_parquet):
        folder = ArchiveFolder(ApiRequest, {'id': pl.String, 'status_code': pl.Int64})

        frame = folder.read(folder.sources(['b.parquet'])).collect()

        self.assertEqual(frame.columns, ['id', 'status_code', FILE_COLUMN])
        self.assertEqual(frame['status_code'].to_list(), [None])


@patch('parquet_archive.query._s3_storage_options', return_value=None)
@patch('parquet_archive.query.get_storage', FakeS3Storage)
@patch('parquet_archive.query.S3Boto3Storage', FakeS3Storage)
class S3PageTest(SimpleTestCase):
    """Reading through the S3 branch (scan_parquet), over local files."""

    def test_page_keeps_new_columns_when_mixing_old_files(self, _):
        hours = [datetime(2025, 1, 1, hour, tzinfo=dt_timezone.utc) for hour in range(1, 7)]
        with tempfile.TemporaryDirectory() as directory:
            old, new = f'{directory}/20250101T000000_old.parquet', f'{directory}/20260101T000000_new.parquet'
            pl.DataFrame({'id': [str(uuid4()) for _ in range(3)], 'requested_at': hours[0::2]}).write_parquet(old)
            pl.DataFrame({
                'id': [str(uuid4()) for _ in range(3)], 'requested_at': hours[1::2], 'status_code': [200, 404, 500]}
            ).write_parquet(new)
            folder = ArchiveFolder(ApiRequest)
            query = ArchiveQuery(ApiRequest, folder, folder.read([new, old])).sort(['requested_at'])

            for _ in range(10):
                self.assertEqual([row.status_code for row in query[0:6]], [None, 200, None, 404, None, 500])


@patch('parquet_archive.query._s3_storage_options', return_value=None)
@patch('parquet_archive.query.get_storage', FakeS3Storage)
@patch('parquet_archive.query.S3Boto3Storage', FakeS3Storage)
class ChangedColumnTypesTest(SimpleTestCase):
    """Files written before a field changed type, read through the S3 branch over local files."""

    def setUp(self):
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = directory.name
        self.old_id, self.new_id = uuid4(), uuid4()

    def _write(self, name, pk, columns, schema):
        path = f'{self.directory}/{name}.parquet'
        pl.DataFrame({'id': [str(pk)], **columns}, schema={'id': pl.String, **schema}).write_parquet(path)
        return path

    def _write_old_and_new(self, column, old, new):
        """Old and new files with the column, each value with its type: (value, polars type)."""
        return (
            self._write('20250101T000000_old', self.old_id, {column: [old[0]]}, {column: old[1]}),
            self._write('20260101T000000_new', self.new_id, {column: [new[0]]}, {column: new[1]}),
        )

    def _query(self, paths, schema_of=None):
        """Query over the files with the columns of the newest one, like the admin."""
        folder = ArchiveFolder(ApiRequest, pl.read_parquet_schema(schema_of or paths[-1]))
        return ArchiveQuery(ApiRequest, folder, folder.read(paths))

    def _rows(self, query):
        return {row.id: row for row in query}

    def test_decimal_with_more_digits_in_the_older_files(self, _):
        paths = self._write_old_and_new(
            'amount', (Decimal('123456789012345.50'), pl.Decimal(17, 2)), (Decimal('1.50'), pl.Decimal(14, 2))
        )
        query = self._query(paths)

        rows = self._rows(query)

        self.assertEqual(rows[self.old_id].amount, Decimal('123456789012345.50'))
        self.assertEqual(rows[self.new_id].amount, Decimal('1.50'))
        self.assertEqual(query.apply_lookups({'amount__gte': ['100']}).count(), 1)

    def test_text_in_the_older_files_of_a_field_that_is_now_a_number(self, _):
        text_id = uuid4()
        old = self._write('20250101T000000_old', self.old_id, {'status_code': ['200']}, {'status_code': pl.String})
        text = self._write('20250201T000000_text', text_id, {'status_code': ['abc']}, {'status_code': pl.String})
        new = self._write('20260101T000000_new', self.new_id, {'status_code': [50]}, {'status_code': pl.Int64})
        query = self._query([old, text, new])

        rows = self._rows(query)

        self.assertEqual((rows[self.old_id].status_code, rows[self.new_id].status_code), (200, 50))
        self.assertEqual(rows[text_id].status_code, 'abc')
        self.assertEqual(getattr(rows[text_id], RAW_VALUES), {'status_code': 'abc'})
        self.assertEqual([row.status_code for row in query.apply_lookups({'status_code__gte': ['100']})], [200])
        self.assertEqual([row.status_code for row in query.sort(['status_code'])], [50, 200, 'abc'])
        self.assertEqual(self._query([old], schema_of=new).apply_lookups({'status_code': ['200']}).count(), 1)

    def test_number_in_the_older_files_of_a_field_that_is_now_text(self, _):
        old, new = self._write_old_and_new('method', (10, pl.Int64), ('get', pl.String))
        query = self._query([old, new])

        rows = self._rows(query)

        self.assertEqual((rows[self.old_id].method, rows[self.new_id].method), ('10', 'get'))
        self.assertEqual([row.id for row in query.apply_lookups({'method__exact': ['10']})], [self.old_id])
        self.assertEqual(self._query([old]).apply_lookups({'method__exact': ['10']}).count(), 1)

    def test_text_in_the_older_files_of_a_field_that_is_now_a_boolean(self, _):
        text_id = uuid4()
        old = self._write('20250101T000000_old', self.old_id, {'success': ['true']}, {'success': pl.String})
        text = self._write('20250201T000000_text', text_id, {'success': ['maybe']}, {'success': pl.String})
        new = self._write('20260101T000000_new', self.new_id, {'success': [True]}, {'success': pl.Boolean})
        query = self._query([old, text, new])

        rows = self._rows(query)

        self.assertEqual((rows[self.old_id].success, rows[self.new_id].success), (True, True))
        self.assertEqual(getattr(rows[text_id], RAW_VALUES), {'success': 'maybe'})
        self.assertEqual(query.apply_lookups({'success__exact': ['1']}).count(), 2)

    def test_duration_column_of_a_field_removed_from_the_model(self, _):
        old, new = self._write_old_and_new(
            'waited', (timedelta(seconds=2), pl.Duration('us')), (timedelta(seconds=3), pl.Duration('us'))
        )
        folder = ArchiveFolder(ApiRequest)

        listed = self._rows(self._query([old, new]))
        detailed = self._rows(ArchiveQuery(ApiRequest, folder, folder.read([old, new])))

        self.assertEqual(set(listed), {self.old_id, self.new_id})
        self.assertEqual(getattr(detailed[self.old_id], EXTRA_COLUMNS), {'waited': timedelta(seconds=2)})

    def test_datetime_column_of_a_field_removed_from_the_model(self, _):
        empty_id = uuid4()
        old = self._write(
            '20250101T000000_old', self.old_id, {'cancelled_at': [utc(2025, 1, 1, 12)]},
            {'cancelled_at': pl.Datetime('us', 'UTC')}
        )
        empty = self._write('20250201T000000_empty', empty_id, {'cancelled_at': [None]}, {'cancelled_at': pl.Datetime})
        new = self._write('20260101T000000_new', self.new_id, {'status_code': [200]}, {'status_code': pl.Int64})
        folder = ArchiveFolder(ApiRequest)

        listed = self._rows(self._query([old, empty, new]))
        detailed = self._rows(ArchiveQuery(ApiRequest, folder, folder.read([old, empty, new])))

        self.assertEqual(set(listed), {self.old_id, empty_id, self.new_id})
        self.assertIn('2025-01-01 12:00:00', getattr(detailed[self.old_id], EXTRA_COLUMNS)['cancelled_at'])
        self.assertEqual(getattr(detailed[empty_id], EXTRA_COLUMNS), {'cancelled_at': None})

    def test_date_in_the_older_files_of_a_field_that_is_now_a_datetime(self, _):
        day, daylight_saving_time_start = date(2025, 1, 10), date(2018, 11, 4)
        old = self._write('20250101T000000_old', self.old_id, {'requested_at': [day]}, {'requested_at': pl.Date})
        oldest = self._write(
            '20180101T000000_oldest', uuid4(), {'requested_at': [daylight_saving_time_start]}, {'requested_at': pl.Date}
        )
        new = self._write(
            '20260101T000000_new', self.new_id, {'requested_at': [utc(2026, 1, 1, 12)]},
            {'requested_at': pl.Datetime('us', 'UTC')}
        )

        rows = self._query([old, oldest, new]).sort(['requested_at'])

        self.assertEqual([row.requested_at for row in rows], [
            start_of_day(daylight_saving_time_start).astimezone(dt_timezone.utc),
            start_of_day(day).astimezone(dt_timezone.utc),
            utc(2026, 1, 1, 12),
        ])

    def test_datetime_in_the_older_files_of_a_field_that_is_now_a_date(self, _):
        old, new = self._write_old_and_new(
            'reference_date', (utc(2025, 1, 1, 1, 30), pl.Datetime('us', 'UTC')), (date(2026, 1, 1), pl.Date)
        )

        rows = self._rows(self._query([old, new]))

        self.assertEqual(rows[self.old_id].reference_date, date(2024, 12, 31))
        self.assertEqual(rows[self.new_id].reference_date, date(2026, 1, 1))

    def test_datetime_without_time_zone_in_the_older_files_is_utc(self, _):
        old, new = self._write_old_and_new(
            'requested_at', (datetime(2025, 1, 10, 12), pl.Datetime('us')),
            (utc(2026, 1, 1, 12), pl.Datetime('us', 'UTC'))
        )

        rows = self._rows(self._query([old, new]))

        self.assertEqual(rows[self.old_id].requested_at, utc(2025, 1, 10, 12))

    def test_file_written_in_the_time_zone_of_the_database(self, _):
        old, new = self._write_old_and_new(
            'requested_at', (utc(2025, 1, 10, 12), pl.Datetime('us', 'America/Sao_Paulo')),
            (utc(2026, 1, 1, 12), pl.Datetime('us', 'UTC'))
        )

        for schema_of in (old, new):
            with self.subTest(schema_of=schema_of):
                query = self._query([old, new], schema_of)

                self.assertEqual(self._rows(query)[self.old_id].requested_at, utc(2025, 1, 10, 12))
                self.assertEqual(query.apply_lookups({'requested_at__lt': ['2025-01-10 12:00:01+00:00']}).count(), 1)

    def test_newest_file_without_any_value_in_a_datetime_column(self, _):
        old, new = self._write_old_and_new(
            'requested_at', (utc(2025, 1, 10, 12), pl.Datetime('us', 'UTC')), (None, pl.Datetime)
        )

        rows = self._rows(self._query([old, new]))

        self.assertEqual(rows[self.old_id].requested_at, utc(2025, 1, 10, 12))
        self.assertIsNone(rows[self.new_id].requested_at)

    def test_value_the_field_no_longer_converts_is_kept_as_it_is_in_the_file(self, _):
        columns = {'headers': ['timeout error'], 'success': ['maybe'], 'customer_id': ['abc'], 'gone': ['x']}
        old = self._write('20250101T000000_old', self.old_id, columns, dict.fromkeys(columns, pl.String))
        new = self._write('20260101T000000_new', self.new_id, {'status_code': [404]}, {'status_code': pl.Int64})

        folder = ArchiveFolder(ApiRequest)

        row = self._rows(self._query([new, old], schema_of=old))[self.old_id]
        without_schema = self._rows(ArchiveQuery(ApiRequest, folder, folder.read([new, old])))

        self.assertEqual((row.headers, row.success, row.customer_id), ('timeout error', 'maybe', None))
        self.assertEqual(
            getattr(row, RAW_VALUES), {'headers': 'timeout error', 'success': 'maybe', 'customer_id': 'abc'}
        )
        self.assertEqual(getattr(without_schema[self.old_id], EXTRA_COLUMNS), {'gone': 'x'})
        self.assertEqual(getattr(without_schema[self.new_id], RAW_VALUES), {})

    def test_empty_value_of_a_field_that_does_not_accept_it(self, _):
        old = self._write('20250101T000000_old', self.old_id, {'status_code': [200]}, {'status_code': pl.Int64})
        new = self._write('20260101T000000_new', self.new_id, {'success': [True]}, {'success': pl.Boolean})

        row = self._rows(self._query([old, new]))[self.old_id]

        self.assertIsNone(row.success)
        self.assertEqual(getattr(row, RAW_VALUES), {})


class QueryWithoutPrimaryKeyTest(ArchiveStorageMixin, TestCase):

    def setUp(self):
        super().setUp()
        schema = {field: type_name for field, type_name in API_REQUEST_CONFIG['schema'].items() if field != 'id'}
        create_policy(config={**API_REQUEST_CONFIG, 'schema': schema})
        for months, status_code in ((6, 200), (5, 404), (4, 500)):
            ApiRequest.objects.create(
                requested_at=timezone.now() - relativedelta(months=months), status_code=status_code
            )
        archive_tables()

    def test_paginates_even_without_the_primary_key_in_the_columns(self):
        query = ArchiveQuery(ApiRequest).sort(['requested_at'])

        self.assertEqual([row.status_code for row in query[1:3]], [404, 500])


class ArchiveFolderTest(ArchivedRequestsMixin, TestCase):

    def test_paths_of_the_model_folder_and_of_its_subfolders(self):
        storage = get_storage()
        storage.save('apirequest/old.parquet', ContentFile(b''))
        storage.save('apirequest/requested_at=2025-01-01/20250101T000000_x.parquet', ContentFile(b''))

        paths = ArchiveFolder(ApiRequest).paths()

        self.assertEqual(sorted(posixpath.dirname(path) for path in paths), ['', '', '', 'requested_at=2025-01-01'])

    def test_files_without_columns_of_the_schema_get_them_empty(self):
        folder = ArchiveFolder(ApiRequest, {'id': pl.String, 'status_code': pl.Int64, 'gone': pl.String})
        paths = folder.paths()

        frame = folder.read(folder.sources(paths)).collect()

        self.assertEqual(frame.columns, ['id', 'status_code', 'gone', FILE_COLUMN])
        self.assertEqual(frame['gone'].to_list(), [None] * 3)
        self.assertEqual(sorted(frame['id'].to_list()), sorted(str(request.id) for request in self.old_requests))

    def test_reading_no_file_returns_an_empty_frame(self):
        self.assertEqual(ArchiveFolder(ApiRequest).read([]).collect().height, 0)


def utc(*args):
    return datetime(*args, tzinfo=dt_timezone.utc)


class PeriodBoundsTest(SimpleTestCase):

    @parameterized.expand([
        ('date_gte_lt', 'reference_date',
         {'reference_date__gte': ['2026-06-10'], 'reference_date__lt': ['2026-06-16']},
         (utc(2026, 6, 10, 3), utc(2026, 6, 16, 3))),
        ('date_exact_with_several_values', 'reference_date', {'reference_date': ['2026-06-12', '2026-06-10']},
         (utc(2026, 6, 10, 3), utc(2026, 6, 13, 3))),
        ('date_lte_and_gt', 'reference_date',
         {'reference_date__lte': ['2026-06-15'], 'reference_date__gt': ['2026-06-01']},
         (utc(2026, 6, 2, 3), utc(2026, 6, 16, 3))),
        ('datetime_gte_lt', 'requested_at',
         {'requested_at__gte': ['2026-06-10 00:00:00-03:00'], 'requested_at__lt': ['2026-06-16 10:00:00+00:00']},
         (utc(2026, 6, 10, 3), utc(2026, 6, 16, 10))),
        ('datetime_lte_and_gt_take_the_next_microsecond', 'requested_at',
         {'requested_at__gt': ['2026-06-10 03:00:00+00:00'], 'requested_at__lte': ['2026-06-16 10:00:00+00:00']},
         (utc(2026, 6, 10, 3, 0, 0, 1), utc(2026, 6, 16, 10, 0, 0, 1))),
        ('naive_datetime_in_the_current_time_zone', 'requested_at', {'requested_at__gte': ['2026-06-10']},
         (utc(2026, 6, 10, 3), None)),
        ('two_lookups_on_each_side_keep_the_period_inside_them', 'reference_date',
         {'reference_date__gte': ['2026-06-10'], 'reference_date__gt': ['2026-06-11'],
          'reference_date__lte': ['2026-06-20'], 'reference_date__lt': ['2026-06-16']},
         (utc(2026, 6, 12, 3), utc(2026, 6, 16, 3))),
        ('ignores_other_fields_and_lookups', 'reference_date',
         {'status_code__gte': ['1'], 'reference_date__isnull': ['True'], 'reference_date__year': ['2026']},
         (None, None))]
    )
    def test_period_bounds(self, _, field, lookups, bounds):
        self.assertEqual(period_bounds(ApiRequest._meta.get_field(field), lookups), bounds)


def archive_file(path, min_date, max_date, rows=1):
    return SimpleNamespace(path=path, rows=rows, min_date=min_date, max_date=max_date)


class FileGroupsTest(SimpleTestCase):

    def test_groups_the_files_whose_ranges_overlap(self):
        files = [
            archive_file('a', utc(2026, 6, 9), utc(2026, 6, 10)),
            archive_file('b', utc(2026, 6, 5), utc(2026, 6, 9)),
            archive_file('c', utc(2026, 6, 6), utc(2026, 6, 7), rows=2),
            archive_file('d', utc(2026, 6, 1), utc(2026, 6, 4)),
        ]

        self.assertEqual(file_groups(files), [
            FileGroup(files[:3], 4, utc(2026, 6, 5), utc(2026, 6, 10)),
            FileGroup(files[3:], 1, utc(2026, 6, 1), utc(2026, 6, 4)),
        ])


class IndexedQueryTest(ArchiveStorageMixin, TestCase):
    """9 requests in 5 files of 2 rows, plus a late file that overlaps two of them."""

    def setUp(self):
        super().setUp()
        create_policy()
        start = timezone.now() - relativedelta(months=4)
        for days in range(9):
            ApiRequest.objects.create(requested_at=start - timedelta(days=days * 3), status_code=days)
        archive_tables()
        self.late = uuid4()
        save_parquet('20250101T000000_late.parquet', {
            'id': [str(self.late)], 'requested_at': [start - timedelta(days=7)], 'status_code': [100],
            'success': [False],
        })
        index_files()
        self.files = list(
            ArchiveFile.objects.order_by('-max_date').values_list('path', 'rows', 'min_date', 'max_date', named=True)
        )
        newest = sorted(file.path for file in self.files)[-1]
        self.folder = ArchiveFolder(ApiRequest, ArchiveFolder(ApiRequest).read_schema(newest))

    def _ids(self, rows):
        return [row.id for row in rows]

    @parameterized.expand([('descending', ['-requested_at', '-pk']), ('ascending', ['requested_at', 'pk'])])
    def test_pages_follow_the_order_of_every_row(self, _, ordering):
        expected = self._ids(ArchiveQuery(ApiRequest).sort(ordering))
        query = IndexedQuery(ApiRequest, self.folder, self.files, ordering=ordering)

        self.assertEqual(query.count(), 10)
        self.assertIn(2, [len(group.files) for group in file_groups(self.files)])
        for start in range(0, 12, 3):
            with self.subTest(start=start):
                self.assertEqual(self._ids(query[start:start + 3]), expected[start:start + 3])
        self.assertEqual(self._ids(query), expected)

    def test_counts_by_the_index_and_reads_only_the_files_of_the_page(self):
        query = IndexedQuery(ApiRequest, self.folder, self.files, ordering=['-requested_at', '-pk'])

        with patch.object(ArchiveFolder, 'read', autospec=True, side_effect=ArchiveFolder.read) as read:
            self.assertEqual(query.count(), 10)
            read.assert_not_called()
            query[0:2]

        sources = {source for call in read.call_args_list for source in call.args[1]}
        self.assertEqual(sources, {self.files[0].path})

    def test_period_counts_the_groups_on_its_edges_by_reading_them(self):
        lookups = {
            'requested_at__gte': [str(self.files[2].min_date)], 'requested_at__lt': [str(self.files[0].max_date)]
        }
        period = period_bounds(ApiRequest._meta.get_field('requested_at'), lookups)
        files = [file for file in self.files if file.max_date >= period[0] and file.min_date < period[1]]
        expected = self._ids(ArchiveQuery(ApiRequest).apply_lookups(lookups).sort(['-requested_at', '-pk']))

        query = IndexedQuery(ApiRequest, self.folder, files, period, lookups, ['-requested_at', '-pk'])

        self.assertEqual(query.count(), len(expected))
        self.assertEqual(self._ids(query), expected)
