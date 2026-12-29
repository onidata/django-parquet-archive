import io
from unittest.mock import patch

from django.apps import apps
from django.contrib.contenttypes.models import ContentType
from django.core import checks
from django.core.management import call_command
from django.db import DatabaseError, connection
from django.test import TestCase

from parquet_archive.checks import check_archive_policies
from parquet_archive.models import ArchivePolicy
from tests.base import API_REQUEST_CONFIG, create_policy
from tests.example.models import Event, Payment


class CheckArchivePoliciesTest(TestCase):

    def test_warns_about_the_active_policies_that_cannot_follow_their_models(self):
        create_policy(config={**API_REQUEST_CONFIG, 'ordering': ['-gone_at']})
        create_policy(Payment, active=False, config={
            'rows_per_file': 1,
            'filter': {'fields': ['gone_on'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-paid_on'],
            'schema': {'id': 'Int64', 'paid_on': 'Date'},
        })

        warnings = checks.run_checks(tags=[checks.Tags.database], databases=['default'])

        self.assertEqual([(warning.id, warning.msg, str(warning.obj)) for warning in warnings], [(
            'parquet_archive.W001', 'The archive policy cannot run: gone_at is no longer in the model.',
            'example.apirequest',
        )])

    def test_checks_the_policies_after_the_ones_of_other_apps_and_of_removed_models(self):
        gone = ContentType.objects.create(app_label='example', model='gone')
        for content_type in (ContentType.objects.get(app_label='auth', model='user'), gone):
            ArchivePolicy.objects.create(content_type=content_type, config=API_REQUEST_CONFIG)
        create_policy(config={**API_REQUEST_CONFIG, 'ordering': ['-gone_at']})
        create_policy(Payment, config={
            'rows_per_file': 1,
            'filter': {'fields': ['paid_on'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-gone_on'],
            'schema': {'id': 'Int64', 'paid_on': 'Date', 'description': 'String'},
        })

        warnings = check_archive_policies([apps.get_app_config('example')], databases=['default'])

        self.assertCountEqual([(warning.id, str(warning.obj)) for warning in warnings], [
            ('parquet_archive.I001', 'example.gone'),
            ('parquet_archive.W001', 'example.apirequest'),
            ('parquet_archive.W001', 'example.payment'),
        ])

    def test_only_the_policies_of_the_apps_checked(self):
        create_policy(config={**API_REQUEST_CONFIG, 'ordering': ['-gone_at']})

        auth = checks.run_checks([apps.get_app_config('auth')], tags=[checks.Tags.database], databases=['default'])
        example = checks.run_checks(
            [apps.get_app_config('example')], tags=[checks.Tags.database], databases=['default']
        )

        self.assertEqual((auth, [warning.id for warning in example]), ([], ['parquet_archive.W001']))

    def test_field_outside_the_saved_columns_points_to_the_column_spec(self):
        create_policy(Payment, config={
            'rows_per_file': 1,
            'filter': {'fields': ['paid_on'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-paid_on'],
            'schema': {'id': 'Int64', 'paid_on': 'Date'},
        })

        warnings = check_archive_policies(databases=['default'])

        self.assertEqual([(warning.id, warning.msg) for warning in warnings], [(
            'parquet_archive.W001',
            'The archive policy cannot run: description is not in the saved columns, archive or exclude it in '
            'PARQUET_ARCHIVE_COLUMNS["example.payment"].',
        )])
        self.assertIn('PARQUET_ARCHIVE_COLUMNS: "fields" archives them and "exclude" leaves them out', warnings[0].hint)
        self.assertIn('keeps the saved columns, so a new field stays out', warnings[0].hint)

    def test_relation_that_the_delete_would_cascade_to_is_a_warning(self):
        create_policy(Event, config={
            'rows_per_file': 1,
            'filter': {'fields': ['happened_at'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-happened_at'],
            'schema': {'id': 'Int64', 'happened_at': 'Datetime'},
        })

        warnings = check_archive_policies(databases=['default'])

        self.assertEqual([(warning.id, warning.msg) for warning in warnings], [(
            'parquet_archive.W001',
            'The archive policy cannot run: its rows are deleted after archiving and these relations prevent it: '
            'example.Delivery.event_ptr (CASCADE).',
        )])
        self.assertIn('SET_NULL does not fix it', warnings[0].hint)
        self.assertNotIn('again in the admin', warnings[0].hint)

    def test_policy_of_a_removed_model_is_an_info(self):
        gone = ContentType.objects.create(app_label='example', model='gone')
        ArchivePolicy.objects.create(content_type=gone, config=API_REQUEST_CONFIG)

        warnings = check_archive_policies(databases=['default'])

        self.assertEqual([(warning.id, warning.level) for warning in warnings], [('parquet_archive.I001', checks.INFO)])
        self.assertIn('When the model was renamed, keep the policy', warnings[0].hint)

    def test_without_databases_does_not_query_them(self):
        create_policy(config={**API_REQUEST_CONFIG, 'ordering': ['-gone_at']})

        with self.assertNumQueries(0):
            self.assertEqual(check_archive_policies(), [])

    def test_database_without_the_tables_of_the_app(self):
        with patch.object(ArchivePolicy.objects, 'using', side_effect=DatabaseError):
            self.assertEqual(check_archive_policies(databases=['default']), [])

    def test_policy_table_of_an_older_version(self):
        create_policy(config={**API_REQUEST_CONFIG, 'ordering': ['-gone_at']})
        with connection.cursor() as cursor:
            if connection.vendor == 'postgresql':
                # NOTE: PostgreSQL refuses ALTER TABLE with the deferred foreign key check of the policy
                cursor.execute('SET CONSTRAINTS ALL IMMEDIATE')
            cursor.execute('ALTER TABLE parquet_archive_archivepolicy DROP COLUMN run_finished_at')

        warnings = check_archive_policies(databases=['default'])

        self.assertEqual([warning.id for warning in warnings], ['parquet_archive.W001'])

    def test_configuration_that_cannot_be_read_is_a_warning(self):
        create_policy(config={key: value for key, value in API_REQUEST_CONFIG.items() if key != 'ordering'})

        warnings = check_archive_policies(databases=['default'])

        self.assertEqual(
            [warning.msg for warning in warnings],
            ["The archive policy cannot run: its configuration could not be read (KeyError: 'ordering')."]
        )

    def test_migrate_shows_the_warning_and_still_runs(self):
        create_policy(config={key: value for key, value in API_REQUEST_CONFIG.items() if key != 'ordering'})
        stderr = io.StringIO()

        call_command('migrate', verbosity=0, skip_checks=False, stdout=io.StringIO(), stderr=stderr)

        self.assertIn('parquet_archive.W001', stderr.getvalue())
