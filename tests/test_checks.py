import io
from unittest.mock import patch

from django.apps import apps
from django.core import checks
from django.core.management import call_command
from django.db import DatabaseError
from django.test import TestCase

from parquet_archive.checks import check_archive_policies
from parquet_archive.models import ArchivePolicy
from tests.base import API_REQUEST_CONFIG, create_policy
from tests.example.models import Payment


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

    def test_only_the_policies_of_the_apps_checked(self):
        create_policy(config={**API_REQUEST_CONFIG, 'ordering': ['-gone_at']})

        auth = checks.run_checks([apps.get_app_config('auth')], tags=[checks.Tags.database], databases=['default'])
        example = checks.run_checks(
            [apps.get_app_config('example')], tags=[checks.Tags.database], databases=['default']
        )

        self.assertEqual((auth, [warning.id for warning in example]), ([], ['parquet_archive.W001']))

    def test_without_databases_does_not_query_them(self):
        create_policy(config={**API_REQUEST_CONFIG, 'ordering': ['-gone_at']})

        with self.assertNumQueries(0):
            self.assertEqual(check_archive_policies(), [])

    def test_database_without_the_tables_of_the_app(self):
        with patch.object(ArchivePolicy.objects, 'using', side_effect=DatabaseError):
            self.assertEqual(check_archive_policies(databases=['default']), [])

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
