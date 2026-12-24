from datetime import timedelta

import polars as pl

from dateutil.relativedelta import relativedelta
from freezegun import freeze_time
from parameterized import parameterized

from django.contrib.contenttypes.models import ContentType
from django.test import TestCase
from django.utils import timezone

from parquet_archive.models import ArchivePolicy
from tests.base import API_REQUEST_CONFIG, create_policy
from tests.example.models import ApiRequest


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

    def test_get_column_types_keeps_the_saved_type_of_a_column_without_a_current_one(self):
        schema = {**API_REQUEST_CONFIG['schema'], 'gone': 'Float64', 'external_code': 'String'}
        policy = create_policy(config={**API_REQUEST_CONFIG, 'schema': schema})

        types = policy.get_column_types()

        self.assertEqual((types['gone'], types['external_code']), ('Float64', 'String'))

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


class ModelProblemsTest(TestCase):

    def _policy(self, **config):
        return create_policy(config={**API_REQUEST_CONFIG, **config})

    def test_policy_that_matches_its_model(self):
        self.assertEqual(self._policy().model_problems(), [])

    def test_type_widened_in_the_model_is_not_a_problem(self):
        schema = {**API_REQUEST_CONFIG['schema'], 'amount': 'Decimal(10, 2)', 'id': 'Int64', 'requested_at': 'Date'}
        policy = self._policy(schema=schema)

        problems = policy.model_problems()

        policy.refresh_from_db()
        self.assertEqual(problems, [])
        self.assertEqual(policy.config['schema'], schema)

    @parameterized.expand([
        ('amount', 'Decimal(18,4)', 'Decimal(14,2)'),
        ('amount', 'Decimal(14,3)', 'Decimal(14,2)'),
        ('reference_date', 'Datetime', 'Date'),
        ('status_code', 'Float64', 'Int64'),
        ('headers', 'String', 'Json'),
        ('url', 'Json', 'String'),
    ])
    def test_type_narrowed_in_the_model_is_a_problem(self, column, saved_type, current_type):
        policy = self._policy(schema={**API_REQUEST_CONFIG['schema'], column: saved_type})

        self.assertEqual(policy.model_problems(), [
            f'{column} is saved as {saved_type} but the field is now {current_type}, which could cut the values'
        ])

    def test_schema_may_name_a_foreign_key_by_its_field_name(self):
        schema = {key: value for key, value in API_REQUEST_CONFIG['schema'].items() if key != 'customer_id'}

        self.assertEqual(self._policy(schema={**schema, 'customer': 'Int64'}).model_problems(), [])

    @parameterized.expand([
        ('decimal_with_a_space', {'schema': {**API_REQUEST_CONFIG['schema'], 'amount': 'Decimal(14, 2)'}}),
        ('primary_key_as_pk', {'schema': {'pk': 'String', 'requested_at': 'Datetime'}}),
        ('field_of_a_relation', {'schema': {**API_REQUEST_CONFIG['schema'], 'customer__name': 'String'}}),
        ('random_ordering', {'ordering': ['-requested_at', '?']}),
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
        ('removed_or_renamed_column', {'schema': {**API_REQUEST_CONFIG['schema'], 'gone': 'String'}},
         'the saved column gone is no longer in the model'),
        ('path_in_the_filter_and_in_the_ordering',
         {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['gone_at']}, 'ordering': ['-gone_at']},
         'gone_at is no longer in the model'),
        ('filter_field', {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['requested_at', 'gone_at']}},
         'gone_at is no longer in the model'),
        ('filter_field_of_a_relation', {'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['customer__gone_at']}},
         'customer__gone_at is no longer in the model'),
        ('ordering', {'ordering': ['-gone_at']}, 'gone_at is no longer in the model'),
        ('transform_of_a_removed_field', {'ordering': ['gone_at__date']}, 'gone_at__date is no longer in the model'),
        ('unsupported_type', {'schema': {**API_REQUEST_CONFIG['schema'], 'external_code': 'String'}},
         'external_code has a type the archive does not support'),
    ])
    def test_problems(self, _, config, problem):
        self.assertEqual(self._policy(**config).model_problems(), [problem])

    def test_model_removed_from_the_project(self):
        gone = ContentType.objects.create(app_label='example', model='gone')
        policy = ArchivePolicy.objects.create(content_type=gone, config=API_REQUEST_CONFIG)

        self.assertEqual(policy.model_problems(), ['its model is no longer in the project'])
        self.assertEqual(policy.get_schema_fields(), list(API_REQUEST_CONFIG['schema']))
