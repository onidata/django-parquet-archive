from datetime import timedelta

import polars as pl

from dateutil.relativedelta import relativedelta
from freezegun import freeze_time
from parameterized import parameterized

from unittest import skipIf, skipUnless

from django.contrib.contenttypes.models import ContentType
from django.db import connection
from django.test import TestCase, override_settings
from django.utils import timezone

from parquet_archive.models import ArchivePolicy
from tests.base import API_REQUEST_CONFIG, SAVED_COLUMNS, create_policy
from tests.example.models import ApiRequest, Payment


@override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
class ArchivePolicyTest(TestCase):

    def test_get_archive_info_converts_config_to_archive_format(self):
        info = create_policy().get_archive_info()

        self.assertIs(info['model'], ApiRequest)
        self.assertEqual(info['rows_per_file'], 2)
        self.assertEqual(info['index_field'], 'requested_at')
        self.assertEqual(info['ordering'], ['-requested_at'])
        self.assertEqual(info['schema']['id'], pl.String)
        self.assertEqual(info['schema']['amount'], pl.Decimal(precision=14, scale=2))
        self.assertEqual(info['schema']['reference_date'], pl.Date)

    def test_get_archive_info_uses_the_current_type_of_each_field(self):
        schema = {**API_REQUEST_CONFIG['schema'], 'amount': 'Decimal(4,1)', 'id': 'Int64', 'headers': 'String'}
        policy = create_policy(config={**API_REQUEST_CONFIG, 'schema': schema})

        info = policy.get_archive_info()

        policy.refresh_from_db()
        self.assertEqual(info['schema']['amount'], pl.Decimal(precision=14, scale=2))
        self.assertEqual(info['schema']['id'], pl.String)
        self.assertEqual(info['json_columns'], ['headers'])
        self.assertEqual(policy.config['schema'], schema)

    def test_get_column_types_of_columns_that_are_not_fields_of_the_model(self):
        schema = {'pk': 'String', 'requested_at': 'Datetime', 'customer': 'String', 'customer__name': 'Int64'}
        policy = create_policy(config={**API_REQUEST_CONFIG, 'schema': schema})

        self.assertEqual(
            policy.get_column_types(),
            {'requested_at': 'Datetime', 'pk': 'String', 'customer': 'Int64', 'customer__name': 'String'}
        )

    @override_settings(PARQUET_ARCHIVE_COLUMNS={})
    def test_get_column_types_keeps_the_saved_type_of_a_column_without_a_current_one(self):
        schema = {**API_REQUEST_CONFIG['schema'], 'customer__gone': 'Float64', 'external_code': 'String'}
        policy = create_policy(config={**API_REQUEST_CONFIG, 'schema': schema})

        types = policy.get_column_types()

        self.assertEqual((types['customer__gone'], types['external_code']), ('Float64', 'String'))

    def test_get_archive_info_keeps_columns_in_model_order(self):
        # NOTE: Postgres jsonb does not keep the key order and it defines the parquet columns
        shuffled_schema = dict(reversed(API_REQUEST_CONFIG['schema'].items()))
        policy = create_policy(config={**API_REQUEST_CONFIG, 'schema': shuffled_schema})

        self.assertEqual(list(policy.get_archive_info()['schema']), list(API_REQUEST_CONFIG['schema']))

    @freeze_time('2026-06-15 12:00:00')
    def test_get_filter_selects_rows_up_to_the_cutoff_calculated_at_run_time(self):
        policy = create_policy()
        cutoff = timezone.now() - relativedelta(months=3)
        at_cutoff = ApiRequest.objects.create(requested_at=cutoff)
        ApiRequest.objects.create(requested_at=cutoff + timedelta(seconds=1))

        ids = list(ApiRequest.objects.filter(policy.get_filter()).values_list('id', flat=True))

        self.assertEqual(ids, [at_cutoff.id])

    @parameterized.expand([
        ('days', timedelta(days=2)),
        ('months', relativedelta(months=2)),
        ('years', relativedelta(years=2)),
    ])
    @freeze_time('2026-12-01 10:00:00')
    def test_get_filter_with_each_unit(self, unit, age):
        policy = create_policy(config={
            **API_REQUEST_CONFIG,
            'filter': {'fields': ['requested_at'], 'keep_for': 2, 'unit': ArchivePolicy.TimeUnit(unit).value},
        })
        at_cutoff = ApiRequest.objects.create(requested_at=timezone.now() - age)
        ApiRequest.objects.create(requested_at=timezone.now() - age + timedelta(seconds=1))

        self.assertEqual(list(ApiRequest.objects.filter(policy.get_filter())), [at_cutoff])

    def test_get_filter_without_date_fields_raises_error(self):
        policy = create_policy()
        policy.config['filter']['fields'] = []

        # NOTE: An empty Q() would select (and delete) the whole table
        with self.assertRaises(ValueError):
            policy.get_filter()

    @parameterized.expand([
        ('ascending', ['requested_at', 'status_code']),
        ('descending', ['-requested_at']),
    ])
    def test_index_field_is_the_date_field_of_the_ordering(self, _, ordering):
        policy = create_policy(config={**API_REQUEST_CONFIG, 'ordering': ordering})

        self.assertEqual(policy.get_index_field(), 'requested_at')

    @parameterized.expand([
        ('without_ordering', []),
        ('not_a_date', ['status_code']),
        ('text_not_null', ['method']),
        ('date_that_accepts_null', ['reference_date']),
        ('date_only_after_another_field', ['status_code', '-requested_at']),
        ('date_of_a_relation', ['customer__registered_at']),
        ('missing_field', ['-gone_at']),
    ])
    def test_without_index_field(self, _, ordering):
        policy = create_policy(config={**API_REQUEST_CONFIG, 'ordering': ordering})

        self.assertIsNone(policy.get_index_field())

    def test_claims_the_indexing_once_while_it_is_pending(self):
        policy = create_policy()

        self.assertTrue(policy.claim_indexing())
        self.assertFalse(policy.claim_indexing())
        self.assertIsNotNone(ArchivePolicy.objects.get().indexing_requested_at)

    def test_claims_the_indexing_and_finds_the_index_field_of_its_own_policy(self):
        policy = create_policy()
        payment_policy = create_policy(Payment, config={
            'rows_per_file': 1,
            'filter': {'fields': ['paid_on'], 'keep_for': 1, 'unit': 'days'},
            'ordering': ['-paid_on'],
            'schema': {'id': 'Int64', 'paid_on': 'Date', 'description': 'String'},
        })

        self.assertTrue(policy.claim_indexing())
        self.assertTrue(payment_policy.claim_indexing())
        self.assertEqual(ArchivePolicy.get_with_index_field(ApiRequest), (policy, 'requested_at'))
        self.assertEqual(ArchivePolicy.get_with_index_field(Payment), (payment_policy, 'paid_on'))

    @parameterized.expand([
        ('pending_for_more_than_an_hour', {'indexing_requested_at': timedelta(hours=-2)}),
        ('finished_after_the_request', {'indexing_requested_at': timedelta(minutes=-5), 'indexed_at': timedelta()}),
    ])
    def test_claims_the_indexing_again(self, _, ago):
        policy = create_policy()
        ArchivePolicy.objects.update(**{field: timezone.now() + delta for field, delta in ago.items()})

        self.assertTrue(policy.claim_indexing())

    def test_index_field_must_be_saved_in_the_archive(self):
        policy = create_policy()
        del policy.config['schema']['requested_at']

        self.assertIsNone(policy.get_index_field())


SCHEMA = {**API_REQUEST_CONFIG['schema'], 'headers': 'Json', 'duration': 'Duration'}


@override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
class ModelProblemsTest(TestCase):

    def _policy(self, **config):
        return create_policy(config={**API_REQUEST_CONFIG, 'schema': SCHEMA, **config})

    def test_policy_that_matches_its_model(self):
        self.assertEqual(self._policy().model_problems(), [])

    def test_type_widened_in_the_model_is_not_a_problem(self):
        schema = {**SCHEMA, 'amount': 'Decimal(10, 2)', 'id': 'Int64', 'requested_at': 'Date'}
        policy = self._policy(schema=schema)

        problems = policy.model_problems()

        policy.refresh_from_db()
        self.assertEqual(problems, [])
        self.assertEqual(policy.config['schema'], schema)

    NARROWED = [
        ('amount', 'Decimal(18,4)', 'Decimal(14,2)'),
        ('amount', 'Decimal(14,3)', 'Decimal(14,2)'),
        ('reference_date', 'Datetime', 'Date'),
        ('status_code', 'Float64', 'Int64'),
        ('headers', 'String', 'Json'),
        ('url', 'Json', 'String'),
    ]

    @parameterized.expand(NARROWED)
    @skipIf(connection.vendor == 'postgresql', 'PostgreSQL leaves the narrowing to the write guard')
    def test_type_narrowed_in_the_model_is_a_problem(self, column, saved_type, current_type):
        policy = self._policy(schema={**SCHEMA, column: saved_type})

        self.assertEqual(policy.model_problems(), [
            f'{column} is saved as {saved_type} but the field is now {current_type}, which could cut the values'
        ])

    @parameterized.expand(NARROWED)
    @skipUnless(connection.vendor == 'postgresql', 'only PostgreSQL reads the values as the database has them')
    def test_type_narrowed_in_the_model_is_left_to_the_write_guard_on_postgresql(self, column, saved_type, _):
        self.assertEqual(self._policy(schema={**SCHEMA, column: saved_type}).model_problems(), [])

    def test_field_outside_the_saved_columns_is_a_problem(self):
        schema = {column: type_name for column, type_name in SCHEMA.items() if column != 'headers'}

        self.assertEqual(self._policy(schema=schema).model_problems(), [
            'headers is not in the saved columns, archive or exclude it in '
            'PARQUET_ARCHIVE_COLUMNS["example.apirequest"]'
        ])

    def test_schema_may_name_a_foreign_key_by_its_field_name(self):
        schema = {key: value for key, value in SCHEMA.items() if key != 'customer_id'}

        self.assertEqual(self._policy(schema={**schema, 'customer': 'Int64'}).model_problems(), [])

    @parameterized.expand([
        ('decimal_with_a_space', {'schema': {**SCHEMA, 'amount': 'Decimal(14, 2)'}}),
        ('primary_key_as_pk', {'schema': {'pk': 'String', **{key: SCHEMA[key] for key in SCHEMA if key != 'id'}}}),
        ('field_of_a_relation', {'schema': {**SCHEMA, 'customer__name': 'String'}}),
        ('random_ordering', {'ordering': ['-requested_at', '?']}),
        ('other_unit_of_the_age', {'filter': {**API_REQUEST_CONFIG['filter'], 'unit': 'weeks'}}),
    ])
    def test_other_columns_and_orderings_that_values_and_order_by_take(self, _, config):
        self.assertEqual(self._policy(**config).model_problems(), [])

    def test_paths_through_relations_attnames_transforms_and_pk_still_exist(self):
        policy = self._policy(
            filter={
                **API_REQUEST_CONFIG['filter'],
                'fields': ['requested_at', 'customer__registered_at', 'requested_at__date', 'headers__sent_at'],
            },
            ordering=['customer_id', '-pk', 'customer__pk'],
        )

        self.assertEqual(policy.model_problems(), [])

    @parameterized.expand([
        ('removed_column_of_a_relation', {'schema': {**SCHEMA, 'customer__gone': 'String'}},
         'the saved column customer__gone is no longer in the model'),
        ('path_in_the_filter_and_in_the_ordering',
         {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['gone_at']}, 'ordering': ['-gone_at']},
         'gone_at is no longer in the model'),
        ('filter_field_of_a_relation', {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['customer__gone_at']}},
         'customer__gone_at is no longer in the model'),
        ('ordering', {'ordering': ['-gone_at']}, 'gone_at is no longer in the model'),
        ('transform_of_a_removed_field', {'ordering': ['gone_at__date']}, 'gone_at__date is no longer in the model'),
        ('filter_field_that_is_no_longer_a_date', {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['url']}},
         'url in the filter is not a date field'),
        ('time_of_the_filter_field', {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['requested_at__time']}},
         'requested_at__time in the filter is not a date field'),
        ('filter_field_through_many_rows',
         {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['retries__requested_at']}},
         'retries__requested_at goes through a relation with many rows, which would repeat the archived rows'),
        ('unit_in_the_singular', {'filter': {**API_REQUEST_CONFIG['filter'], 'unit': 'day'}},
         'day is not a unit of the age (days, months or years)'),
    ])
    def test_problems(self, _, config, problem):
        self.assertEqual(self._policy(**config).model_problems(), [problem])

    def test_saved_column_that_left_the_model_and_the_table_is_skipped(self):
        policy = self._policy(schema={**SCHEMA, 'gone': 'String'})

        self.assertEqual(policy.model_problems(), [])
        self.assertEqual(policy.get_dropped_fields(), ['gone'])
        self.assertNotIn('gone', policy.get_schema_fields())

    def test_problems_after_a_skipped_and_a_removed_column(self):
        policy = self._policy(schema={'gone': 'String', **SCHEMA, 'customer__gone': 'String', 'customer__left': 'Date'})

        self.assertEqual(policy.model_problems(), [
            'the saved column customer__gone is no longer in the model',
            'the saved column customer__left is no longer in the model',
        ])

    @override_settings(PARQUET_ARCHIVE_COLUMNS={'example.apirequest': {'exclude': ['external_code', 'customer']}})
    def test_foreign_key_excluded_by_its_field_name_is_not_archived(self):
        self.assertNotIn('customer_id', self._policy().get_schema_fields())

    def test_filter_field_that_left_the_model_is_a_problem(self):
        policy = self._policy(filter={**API_REQUEST_CONFIG['filter'], 'fields': ['requested_at', 'gone_at']})

        self.assertEqual(policy.model_problems(), ['gone_at is no longer in the model'])

    @override_settings(PARQUET_ARCHIVE_COLUMNS={})
    def test_saved_column_of_an_unsupported_type_is_a_problem(self):
        policy = self._policy(schema={**SCHEMA, 'external_code': 'String'})

        self.assertEqual(policy.model_problems(), ['external_code has a type the archive does not support'])

    @override_settings(PARQUET_ARCHIVE_COLUMNS={})
    def test_field_of_an_unsupported_type_outside_the_saved_columns_is_a_problem(self):
        self.assertEqual(self._policy().model_problems(), [
            'external_code is not in the saved columns, archive or exclude it in '
            'PARQUET_ARCHIVE_COLUMNS["example.apirequest"]'
        ])

    def test_excluded_field_is_not_archived_even_if_saved(self):
        policy = self._policy(schema={**SCHEMA, 'external_code': 'String'})

        self.assertEqual(policy.model_problems(), [])
        self.assertNotIn('external_code', policy.get_schema_fields())

    def test_model_removed_from_the_project(self):
        gone = ContentType.objects.create(app_label='example', model='gone')
        policy = ArchivePolicy.objects.create(content_type=gone, config=API_REQUEST_CONFIG)

        self.assertEqual(policy.model_problems(), ['its model is no longer in the project'])
        self.assertEqual(policy.get_dropped_fields(), [])
        self.assertEqual(policy.get_column_types(), API_REQUEST_CONFIG['schema'])
        self.assertEqual(policy.get_schema_fields(), list(API_REQUEST_CONFIG['schema']))
