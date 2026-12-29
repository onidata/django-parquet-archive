import io
from datetime import date
from unittest.mock import patch

from dateutil.relativedelta import relativedelta
from parameterized import parameterized

import polars as pl

from django.conf import settings
from django.contrib.contenttypes.models import ContentType
from django.core.checks import run_checks
from django.core.management import call_command
from django.core.management.base import SystemCheckError
from django.db import connection, models
from django.test import TestCase, override_settings
from django.test.utils import isolate_apps
from django.utils import timezone

from parquet_archive.archive import ArchiveError, archive_tables
from parquet_archive.conf import get_storage
from parquet_archive.models import ArchivePolicy, spec_problems, table_columns
from parquet_archive.query import ArchiveFolder
from tests.base import SAVED_COLUMNS, ArchiveStorageMixin, create_policy
from tests.example.models import ApiRequest, Delivery


ALL = {'*': {'fields': '__all__', 'exclude': ['external_code']}}
ALL_COLUMNS = [
    'id', 'requested_at', 'url', 'method', 'body', 'status_code', 'amount', 'success', 'reference_date', 'headers',
    'duration', 'customer_id', 'retry_of_id',
]


class CodeSpecTest(ArchiveStorageMixin, TestCase):

    def setUp(self):
        super().setUp()
        self.policy = create_policy()
        self.old = ApiRequest.objects.create(
            requested_at=timezone.now() - relativedelta(months=6), method='post', headers={'a': 1}
        )

    def _add_column(self, table, column):
        with connection.cursor() as cursor:
            if connection.vendor == 'postgresql':
                # NOTE: PostgreSQL refuses ALTER TABLE with the deferred foreign key checks of the rows of the test
                cursor.execute('SET CONSTRAINTS ALL IMMEDIATE')
            cursor.execute(f'ALTER TABLE {table} ADD COLUMN {column} varchar(20)')

    def _archived(self, model=ApiRequest):
        folder = ArchiveFolder(model)
        frames = []
        for path in folder.paths():
            with get_storage().open(f'{model.__name__.lower()}/{path}', 'rb') as file:
                frames.append(pl.read_parquet(file))
        return pl.concat(frames)

    def _archived_columns(self, model=ApiRequest):
        return list(self._archived(model).columns)

    def _spec_errors(self, spec):
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            return [error.msg for error in run_checks() if error.id == 'parquet_archive.E003']

    def test_all_fields_archives_the_fields_outside_the_saved_schema(self):
        with self.settings(PARQUET_ARCHIVE_COLUMNS=ALL):
            archive_tables()

        self.assertFalse(ApiRequest.objects.exists())
        self.assertEqual(self._archived_columns(), ALL_COLUMNS)

    def test_excluded_field_is_not_archived(self):
        spec = {'example.apirequest': {'fields': '__all__', 'exclude': ['body', 'external_code']}}
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            archive_tables()

        self.assertNotIn('body', self._archived_columns())

    def test_field_neither_in_fields_nor_in_exclude_stops_the_policy_and_fails_the_check(self):
        listed = [column for column in ALL_COLUMNS if column != 'duration']
        spec = {'example.apirequest': {'fields': listed, 'exclude': ['external_code']}}
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            with self.assertRaises(ArchiveError), self.assertLogs('parquet_archive.archive', level='ERROR'):
                archive_tables()
            errors = [error for error in run_checks() if error.id == 'parquet_archive.E003']

        self.assertTrue(ApiRequest.objects.exists())
        self.assertEqual(len(errors), 1)
        self.assertIn('duration is neither in fields nor in exclude', errors[0].msg)

    def test_unsupported_type_selected_by_all_fields_stops_the_policy(self):
        with self.settings(PARQUET_ARCHIVE_COLUMNS={'*': {'fields': '__all__'}}):
            with self.assertRaises(ArchiveError), self.assertLogs('parquet_archive.archive', level='ERROR') as logs:
                archive_tables()

        self.assertTrue(ApiRequest.objects.exists())
        self.assertIn('external_code has a type the archive does not support', '\n'.join(logs.output))

    def test_unknown_model_and_name_fail_the_check(self):
        spec = {
            'example.gone': {'fields': '__all__'},
            'example.apirequest': {'fields': '__all__', 'exclude': ['nope', 'external_code']},
        }
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            errors = [error for error in run_checks() if error.id.startswith('parquet_archive.E')]
            ids = sorted(error.id for error in errors)

        self.assertEqual(ids, ['parquet_archive.E002', 'parquet_archive.E003'])

    def test_every_entry_and_name_with_a_problem_is_in_the_check(self):
        spec = {
            1: {},
            'example.order': '__all__',
            '*': {'exclude': ['id']},
            'apirequest': {},
            'other.request': {},
            'example.Payment': {},
            'example.delivery': {'exclude': ['event_ptr_id']},
            'example.apirequest': {'fields': ['id', 'nope'], 'exclude': ['external_code']},
        }
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            errors = [error for error in run_checks() if error.id.startswith('parquet_archive.')]

        self.assertEqual([error.id.removeprefix('parquet_archive.') for error in errors[:7]], [
            'E005', 'E005', 'E003', 'E002', 'W002', 'E002', 'E003',
        ])
        self.assertIn('event_ptr_id is the primary key', errors[6].msg)
        self.assertIn('nope in the column spec is not a field of the model', errors[7].msg)
        self.assertIn('requested_at is neither in fields nor in exclude', errors[8].msg)

    def test_project_without_the_setting(self):
        with self.settings():
            del settings.PARQUET_ARCHIVE_COLUMNS
            errors = [error for error in run_checks() if error.id.startswith('parquet_archive.')]

        self.assertEqual(errors, [])

    def test_app_not_installed_is_a_warning_so_the_migrate_of_the_clients_without_the_app_runs(self):
        spec = {'personalizations.legacyrequest': {'fields': '__all__', 'exclude': ['document']}}
        stderr = io.StringIO()

        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            call_command('migrate', verbosity=0, skip_checks=False, stdout=io.StringIO(), stderr=stderr)

        self.assertIn(
            'parquet_archive.W002) personalizations.legacyrequest in PARQUET_ARCHIVE_COLUMNS is skipped: no installed '
            'app has the label personalizations.',
            stderr.getvalue(),
        )

    @parameterized.expand([
        ('model', 'example.ApiRequest', (
            'example.ApiRequest in PARQUET_ARCHIVE_COLUMNS is not found by the archive, which looks up '
            'example.apirequest (as in ContentType).'
        )),
        ('app', 'Example.apirequest', 'Example.apirequest in PARQUET_ARCHIVE_COLUMNS is not a model.'),
    ])
    def test_label_with_capitals_fails_the_check_since_the_archive_does_not_find_it(self, _, label, message):
        spec = {
            label: {'fields': '__all__', 'exclude': ['body', 'external_code']},
            '*': {'fields': '__all__', 'exclude': ['external_code']},
        }
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            errors = [(error.id, error.msg) for error in run_checks() if error.id.startswith('parquet_archive.')]
            columns = self.policy.get_schema_fields()

        self.assertEqual(errors, [('parquet_archive.E002', message)])
        self.assertIn('body', columns)

    @parameterized.expand([
        ('model', 'example.apirequest', {'fields': '__all__', 'exclude': ['id', 'external_code']}),
        ('saved_columns', 'example.apirequest', {'exclude': ['id', 'external_code']}),
        ('wildcard', '*', {'fields': '__all__', 'exclude': ['id', 'external_code']}),
    ])
    def test_primary_key_in_exclude_fails_the_check_and_stops_the_policy(self, _, label, spec):
        with self.settings(PARQUET_ARCHIVE_COLUMNS={label: spec}):
            errors = [error.id for error in run_checks() if error.id.startswith('parquet_archive.E')]
            with self.assertRaises(ArchiveError), self.assertLogs('parquet_archive.archive', level='ERROR') as logs:
                archive_tables()

        self.assertEqual(errors, ['parquet_archive.E003'])
        self.assertIn('id is the primary key', '\n'.join(logs.output))
        self.assertTrue(ApiRequest.objects.exists())

    @parameterized.expand([
        ('setting', None, 'PARQUET_ARCHIVE_COLUMNS is not a dict of column specs by "app_label.model" or "*".'),
        ('spec', {'example.apirequest': '__all__'}, (
            'PARQUET_ARCHIVE_COLUMNS["example.apirequest"] is malformed: the column spec is not a dict, e.g. '
            '{"fields": "__all__", "exclude": ["notes"]}.'
        )),
        ('wildcard', {'*': '__all__'}, (
            'PARQUET_ARCHIVE_COLUMNS["*"] is malformed: the column spec is not a dict, e.g. {"fields": "__all__", '
            '"exclude": ["notes"]}.'
        )),
        ('key', {'example.apirequest': {'fields': '__all__', 'exlude': ['external_code']}}, (
            'PARQUET_ARCHIVE_COLUMNS["example.apirequest"] is malformed: exlude is not a key of the column spec, '
            'which takes fields, exclude, filter, ordering and ignore_db_columns.'
        )),
        ('fields', {'example.apirequest': {'fields': 'id', 'exclude': ['external_code']}}, (
            'PARQUET_ARCHIVE_COLUMNS["example.apirequest"] is malformed: fields in the column spec is neither '
            '"__all__" nor a list of names.'
        )),
        ('exclude', {'example.apirequest': {'fields': '__all__', 'exclude': 'external_code'}}, (
            'PARQUET_ARCHIVE_COLUMNS["example.apirequest"] is malformed: exclude in the column spec is not a list of '
            'names.'
        )),
        ('model_as_key', {ApiRequest: {'fields': '__all__', 'exclude': ['external_code']}}, (
            "PARQUET_ARCHIVE_COLUMNS[<class 'tests.example.models.ApiRequest'>] is malformed: the key is not a text "
            'like "app_label.model" or "*".'
        )),
        ('tuple_as_key', {('example', 'apirequest'): {'fields': '__all__', 'exclude': ['external_code']}}, (
            "PARQUET_ARCHIVE_COLUMNS[('example', 'apirequest')] is malformed: the key is not a text like "
            '"app_label.model" or "*".'
        )),
    ])
    def test_malformed_spec_fails_the_check_with_the_expected_format(self, _, specs, message):
        with self.settings(PARQUET_ARCHIVE_COLUMNS=specs):
            errors = [(error.id, error.msg) for error in run_checks() if error.id.startswith('parquet_archive.E')]

        self.assertEqual(errors, [('parquet_archive.E005', message)])

    def test_malformed_spec_stops_the_policy_when_the_checks_are_skipped(self):
        self._add_column('example_apirequest', 'note')
        spec = {'fields': '__all__', 'exclude': ['external_code'], 'ignore_db_columns': 'legacy_note'}

        with self.settings(PARQUET_ARCHIVE_COLUMNS={'example.apirequest': spec}):
            with self.assertRaises(ArchiveError), self.assertLogs('parquet_archive.archive', level='ERROR') as logs:
                archive_tables()

        self.assertTrue(ApiRequest.objects.exists())
        self.assertIn('ignore_db_columns in the column spec is not a list of names', '\n'.join(logs.output))

    def test_ignore_db_columns_in_the_wildcard_fails_the_check(self):
        spec = {'*': {'fields': '__all__', 'exclude': ['external_code'], 'ignore_db_columns': ['legacy_note']}}
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            errors = [(error.id, error.msg) for error in run_checks() if error.id.startswith('parquet_archive.E')]

        self.assertEqual(errors, [(
            'parquet_archive.E004',
            'ignore_db_columns in PARQUET_ARCHIVE_COLUMNS["*"] would delete the values of those columns in every '
            'archived table without archiving them, declare it in the column spec of each model.',
        )])

    def test_ignore_db_columns_in_the_wildcard_stops_the_policy_when_the_checks_are_skipped(self):
        self._add_column('example_apirequest', 'legacy_note')
        spec = {'*': {'fields': '__all__', 'exclude': ['external_code'], 'ignore_db_columns': ['legacy_note']}}

        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            with self.assertRaises(ArchiveError), self.assertLogs('parquet_archive.archive', level='ERROR') as logs:
                archive_tables()

        self.assertTrue(ApiRequest.objects.exists())
        self.assertIn('ignore_db_columns in PARQUET_ARCHIVE_COLUMNS["*"]', '\n'.join(logs.output))

    def test_column_not_in_the_model_stops_the_policy(self):
        self._add_column('example_apirequest', 'legacy_note')
        with connection.cursor() as cursor:
            cursor.execute("UPDATE example_apirequest SET legacy_note = 'kept'")

        with self.assertRaises(ArchiveError), self.assertLogs('parquet_archive.archive', level='ERROR') as logs:
            archive_tables()

        self.assertTrue(ApiRequest.objects.exists())
        self.assertIn('legacy_note', '\n'.join(logs.output))

    def test_ignored_column_not_in_the_model_is_archived_without_it(self):
        self._add_column('example_apirequest', 'legacy_note')
        spec = {
            'example.apirequest': {
                'fields': '__all__', 'exclude': ['external_code'], 'ignore_db_columns': ['legacy_note']
            },
        }

        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            archive_tables()

        self.assertFalse(ApiRequest.objects.exists())

    def test_column_not_in_the_model_is_a_problem_of_the_policy(self):
        self._add_column('example_apirequest', 'legacy_note')

        with self.settings(PARQUET_ARCHIVE_COLUMNS=ALL):
            self.assertEqual(self.policy.model_problems(), [
                'its table has columns that are not in the model (legacy_note), whose values would be deleted without '
                'being archived'
            ])

    def test_table_of_another_schema(self):
        table = 'public"."example_apirequest' if connection.vendor == 'postgresql' else 'main"."example_apirequest'
        self._add_column('example_apirequest', 'legacy_note')

        with patch.object(ApiRequest._meta, 'db_table', table):
            columns = [column for _table, column in table_columns(ApiRequest)]

        self.assertIn('requested_at', columns)
        self.assertIn('legacy_note', columns)

    @parameterized.expand([('removed_from_state',), ('address',)])
    def test_column_of_a_parent_table_not_in_the_model_stops_the_policy(self, column):
        ArchivePolicy.objects.all().delete()
        config = {
            'rows_per_file': 10,
            'filter': {'fields': ['happened_at'], 'keep_for': 3, 'unit': 'months'},
            'ordering': ['happened_at'],
            'schema': {'id': 'Int64', 'event_ptr_id': 'Int64', 'happened_at': 'Datetime', 'address': 'String'},
        }
        ArchivePolicy.objects.create(content_type=ContentType.objects.get_for_model(Delivery), config=config)
        Delivery.objects.create(happened_at=timezone.now() - relativedelta(months=6), address='x')
        self._add_column('example_event', column)

        with self.assertRaises(ArchiveError), self.assertLogs('parquet_archive.archive', level='ERROR') as logs:
            archive_tables()

        self.assertTrue(Delivery.objects.exists())
        self.assertIn(f'not in the model ({column})', '\n'.join(logs.output))

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_columns_of_the_table_and_of_its_parent(self):
        self.assertEqual(sorted(table_columns(Delivery)), [
            ('example_delivery', 'address'), ('example_delivery', 'event_ptr_id'), ('example_event', 'happened_at'),
            ('example_event', 'id'),
        ])

    def test_saved_column_that_left_the_model_but_not_the_table_stops_the_policy(self):
        self._add_column('example_apirequest', 'gone_note')
        self.policy.config['schema'] = {**self.policy.config['schema'], 'headers': 'Json', 'duration': 'Duration'}
        self.policy.config['schema']['gone_note'] = 'String'
        self.policy.save()

        self.assertEqual(self.policy.model_problems(), [
            'its table has columns that are not in the model (gone_note), whose values would be deleted without being '
            'archived'
        ])

    def test_ignored_saved_column_that_left_the_model_but_not_the_table_is_skipped(self):
        self._add_column('example_apirequest', 'gone_note')
        self.policy.config['schema']['gone_note'] = 'String'
        self.policy.save()
        spec = {
            'example.apirequest': {
                'exclude': ['headers', 'duration', 'external_code'], 'ignore_db_columns': ['gone_note']
            },
        }

        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            self.assertEqual(self.policy.model_problems(), [])
            archive_tables()

        self.assertNotIn('gone_note', self._archived_columns())

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_saved_column_that_left_the_model_and_the_table_is_skipped(self):
        self.policy.config['schema'] = {**self.policy.config['schema'], 'headers': 'Json', 'duration': 'Duration'}
        self.policy.config['schema']['gone_note'] = 'String'
        self.policy.save()

        with self.assertLogs('parquet_archive.archive', level='INFO') as logs:
            archive_tables()

        self.assertIn('skips the saved fields that left the model and table: gone_note.', logs.output[1])
        self.assertNotIn('gone_note', self._archived_columns())
        self.assertFalse(ApiRequest.objects.filter(pk=self.old.pk).exists())

    def test_filter_and_ordering_of_the_spec_replace_the_saved_ones(self):
        old_reference = ApiRequest.objects.create(reference_date=date(2020, 1, 1), method='get')
        spec = {
            'example.apirequest': {
                'fields': '__all__', 'exclude': ['external_code'], 'filter': ['reference_date'],
                'ordering': ['status_code'],
            },
        }

        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            info = self.policy.get_archive_info()
            archive_tables()

        self.assertEqual(info['ordering'], ['status_code'])
        self.assertEqual(list(ApiRequest.objects.all()), [self.old])
        self.assertEqual(self._archived()['id'].to_list(), [str(old_reference.id)])
        self.assertEqual(self.policy.config['filter']['fields'], ['requested_at'])

    def test_filter_and_ordering_that_are_not_fields_fail_the_check(self):
        spec = {
            'fields': '__all__', 'exclude': ['external_code'],
            'filter': [
                'requested_at', 'requested_at__date', 'customer__registered_at', 'gone_at', 'status_code',
                'customer__gone_at', 'requested_at__time',
            ],
            'ordering': [
                '-gone_at', '?', 'customer_id', '-customer__name', 'customer__gone', 'requested_at__year', 'headers__a',
                'url__nope',
            ],
        }

        errors = self._spec_errors({'example.apirequest': spec})

        prefix = 'The column spec of example.apirequest does not match the model: '
        self.assertEqual(errors, [
            f'{prefix}gone_at in the filter of the column spec is not a date field of the model.',
            f'{prefix}status_code in the filter of the column spec is not a date field of the model.',
            f'{prefix}customer__gone_at in the filter of the column spec is not a date field of the model.',
            f'{prefix}requested_at__time in the filter of the column spec is not a date field of the model.',
            f'{prefix}-gone_at in the ordering of the column spec is not a field of the model.',
            f'{prefix}customer__gone in the ordering of the column spec is not a field of the model.',
            f'{prefix}url__nope in the ordering of the column spec is not a field of the model.',
        ])

    def test_filter_and_ordering_that_repeat_the_rows_fail_the_check(self):
        spec = {
            'fields': '__all__', 'exclude': ['external_code'],
            'filter': ['requested_at', 'retry_of__requested_at', 'retries__requested_at'],
            'ordering': ['customer__name', '-customer__requests__requested_at'],
        }

        prefix = 'The column spec of example.apirequest does not match the model: '
        suffix = 'goes through a relation with many rows, which would repeat the archived rows.'
        self.assertEqual(self._spec_errors({'example.apirequest': spec}), [
            f'{prefix}retries__requested_at in the filter of the column spec {suffix}',
            f'{prefix}-customer__requests__requested_at in the ordering of the column spec {suffix}',
        ])

    def test_field_in_fields_and_in_exclude_fails_the_check(self):
        columns = [column for column in ALL_COLUMNS if column != 'customer_id']
        spec = {'fields': [*columns, 'customer'], 'exclude': ['external_code', 'customer_id']}

        self.assertEqual(self._spec_errors({'example.apirequest': spec}), [
            'The column spec of example.apirequest does not match the model: customer_id is both in fields and in '
            'exclude of the column spec.'
        ])

    @isolate_apps('tests.example')
    def test_part_of_a_composite_primary_key_cannot_be_excluded(self):
        class Seat(models.Model):
            pk = models.CompositePrimaryKey('row', 'number')
            row = models.IntegerField()
            number = models.IntegerField()

            class Meta:
                app_label = 'example'

        self.assertEqual(spec_problems(Seat, {'exclude': ['number']}), [
            'number is the primary key, which the archive always saves, and cannot be excluded'
        ])

    def test_empty_filter_fails_the_check(self):
        spec = {'fields': '__all__', 'exclude': ['external_code'], 'filter': []}

        self.assertEqual(self._spec_errors({'example.apirequest': spec}), [
            'The column spec of example.apirequest does not match the model: the filter of the column spec has no '
            'date fields.'
        ])

    def test_makemigrations_check_fails_with_a_field_without_a_decision(self):
        spec = {'example.apirequest': {'fields': ['id', 'requested_at'], 'exclude': ['external_code']}}

        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec), self.assertRaises(SystemCheckError) as raised:
            call_command(
                'makemigrations', check=True, dry_run=True, skip_checks=False, stdout=io.StringIO(),
                stderr=io.StringIO(),
            )

        self.assertIn('url is neither in fields nor in exclude', str(raised.exception))

    def test_json_is_archived_as_the_text_of_the_database(self):
        with connection.cursor() as cursor:
            cursor.execute(
                'UPDATE example_apirequest SET headers = %s', ['{"n": 1.00, "v": 0.1234567890123456789}']
            )

        with self.settings(PARQUET_ARCHIVE_COLUMNS=ALL):
            archive_tables()

        self.assertEqual(self._archived()['headers'].to_list(), ['{"n": 1.00, "v": 0.1234567890123456789}'])
