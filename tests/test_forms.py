from parameterized import parameterized

from django.contrib.contenttypes.models import ContentType
from django.test import TestCase, override_settings

from parquet_archive.forms import ArchivePolicyForm
from tests.base import API_REQUEST_CONFIG, SAVED_COLUMNS, create_policy
from tests.example.models import ApiRequest, Customer


class ArchivePolicyFormTest(TestCase):

    def _form_data(self, model=ApiRequest, **kwargs):
        return {
            'content_type': ContentType.objects.get_for_model(model).pk,
            'active': True,
            'date_fields': ['requested_at'],
            'keep_for': 3,
            'unit': 'months',
            'rows_per_file': 3000,
            'ordering': '-requested_at',
            'columns': ['requested_at', 'status_code'],
            **kwargs
        }

    def _choices(self, form, field):
        return [value for value, _ in form.fields[field].choices]

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_saves_config_with_schema_derived_from_columns_and_primary_key(self):
        form = ArchivePolicyForm(data=self._form_data())

        self.assertTrue(form.is_valid(), form.errors)
        policy = form.save()

        self.assertEqual(policy.content_type, ContentType.objects.get_for_model(ApiRequest))
        self.assertEqual(policy.config, {
            'rows_per_file': 3000,
            'filter': {'fields': ['requested_at'], 'keep_for': 3, 'unit': 'months'},
            'ordering': ['-requested_at'],
            'schema': {'id': 'String', 'requested_at': 'Datetime', 'status_code': 'Int64'},
        })

    def test_form_reproduces_saved_config(self):
        row_filter = API_REQUEST_CONFIG['filter']
        form = ArchivePolicyForm(data=self._form_data(
            date_fields=row_filter['fields'],
            keep_for=row_filter['keep_for'],
            unit=row_filter['unit'],
            rows_per_file=API_REQUEST_CONFIG['rows_per_file'],
            ordering=','.join(API_REQUEST_CONFIG['ordering']),
            columns=[field for field in API_REQUEST_CONFIG['schema'] if field != 'id'],
        ))

        self.assertTrue(form.is_valid(), form.errors)
        self.assertEqual(form.save().config, API_REQUEST_CONFIG)

    def test_without_model_does_not_list_fields(self):
        form = ArchivePolicyForm()

        for field in ('date_fields', 'ordering', 'columns'):
            with self.subTest(field=field):
                self.assertEqual(self._choices(form, field), [])
                self.assertEqual(form.fields[field].help_text, 'Choose the model to list its fields.')

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_creation_lists_fields_of_the_chosen_model_already_selected(self):
        form = ArchivePolicyForm(initial={'content_type': str(ContentType.objects.get_for_model(ApiRequest).pk)})

        supported_columns = [
            'requested_at', 'url', 'method', 'body', 'status_code', 'amount', 'success', 'reference_date',
            'headers', 'duration', 'customer_id', 'retry_of_id',
        ]
        self.assertEqual(self._choices(form, 'columns'), supported_columns)
        self.assertEqual(form.initial['columns'], supported_columns)
        self.assertIn('Not supported in the archive (encrypted fields, custom value objects...): external_code.',
                      form.fields['columns'].help_text)
        self.assertEqual(
            self._choices(form, 'date_fields'),
            ['requested_at', 'reference_date', 'customer__registered_at', 'retry_of__requested_at',
             'retry_of__reference_date']
        )
        self.assertIn('-requested_at', self._choices(form, 'ordering'))

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_ordering_field_is_always_saved(self):
        form = ArchivePolicyForm(data=self._form_data(ordering='-reference_date', columns=['status_code']))

        self.assertTrue(form.is_valid(), form.errors)
        self.assertEqual(
            form.save().config['schema'], {'id': 'String', 'status_code': 'Int64', 'reference_date': 'Date'}
        )

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_without_ordering_saves_only_the_columns(self):
        form = ArchivePolicyForm(data=self._form_data(ordering='', columns=['status_code']))

        self.assertTrue(form.is_valid(), form.errors)
        config = form.save().config
        self.assertEqual(config['ordering'], [])
        self.assertEqual(config['schema'], {'id': 'String', 'status_code': 'Int64'})

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_rejects_column_without_supported_type(self):
        form = ArchivePolicyForm(data=self._form_data(columns=['external_code']))

        self.assertFalse(form.is_valid())
        self.assertIn('external_code', form.errors['columns'][0])

    @parameterized.expand([('url',), ('missing_field',), ('requested_at__field',)])
    def test_rejects_date_field_outside_the_choices(self, date_field):
        form = ArchivePolicyForm(data=self._form_data(date_fields=[date_field]))

        self.assertFalse(form.is_valid())
        self.assertIn(date_field, form.errors['date_fields'][0])

    def test_rejects_ordering_by_missing_field(self):
        form = ArchivePolicyForm(data=self._form_data(ordering='-missing_field'))

        self.assertFalse(form.is_valid())
        self.assertIn('-missing_field', form.errors['ordering'][0])

    def test_rejects_model_with_relations_blocking_delete(self):
        form = ArchivePolicyForm(data=self._form_data(
            Customer, date_fields=['registered_at'], ordering='', columns=['name']
        ))

        self.assertFalse(form.is_valid())
        self.assertIn('example.ApiRequest.customer (PROTECT)', form.errors['content_type'][0])

    def test_editing_fills_fields_with_the_saved_config(self):
        form = ArchivePolicyForm(instance=create_policy())

        self.assertEqual(form.initial['date_fields'], ['requested_at'])
        self.assertEqual(form.initial['keep_for'], 3)
        self.assertEqual(form.initial['unit'], 'months')
        self.assertEqual(form.initial['rows_per_file'], 2)
        self.assertEqual(form.initial['ordering'], '-requested_at')
        self.assertEqual(
            form.initial['columns'], [field for field in API_REQUEST_CONFIG['schema'] if field != 'id']
        )

    def test_saving_again_rejects_the_saved_date_field_and_ordering_no_longer_in_the_model(self):
        policy = create_policy(config={
            **API_REQUEST_CONFIG, 'filter': {**API_REQUEST_CONFIG['filter'], 'fields': ['gone_at']},
            'ordering': ['-gone_at'],
        })
        form = ArchivePolicyForm(instance=policy, data=self._form_data(date_fields=['gone_at'], ordering='-gone_at'))

        self.assertFalse(form.is_valid())
        self.assertEqual(form.errors['date_fields'], ['gone_at is no longer in the model.'])
        self.assertEqual(form.errors['ordering'], ['gone_at is no longer in the model.'])

    def test_saving_again_fixes_a_changed_type_and_a_removed_column(self):
        policy = create_policy(config={
            **API_REQUEST_CONFIG,
            'schema': {**API_REQUEST_CONFIG['schema'], 'amount': 'Decimal(10,2)', 'gone': 'String'},
        })
        form = ArchivePolicyForm(instance=policy, data=self._form_data(columns=['requested_at', 'amount']))

        self.assertTrue(form.is_valid(), form.errors)
        self.assertEqual(form.save().model_problems(), [])

    def test_editing_keeps_saved_date_field_ordering_and_unit_outside_the_choices(self):
        policy = create_policy(config={
            **API_REQUEST_CONFIG,
            'filter': {'fields': ['retry_of__customer__registered_at'], 'keep_for': 8, 'unit': 'weeks'},
            'ordering': ['requested_at', '-status_code'],
        })

        form = ArchivePolicyForm(instance=policy)

        self.assertEqual(self._choices(form, 'unit'), ['days', 'months', 'years', 'weeks'])
        self.assertIn('retry_of__customer__registered_at', self._choices(form, 'date_fields'))
        self.assertIn('requested_at,-status_code', self._choices(form, 'ordering'))

    @parameterized.expand([
        ('of_the_model', {'example.apirequest': {'fields': '__all__', 'exclude': ['external_code', 'body']}}),
        ('of_every_model', {'*': {'fields': '__all__', 'exclude': ['external_code', 'body']}}),
    ])
    def test_columns_declared_in_the_settings_are_not_changed_in_the_form(self, _, spec):
        declared = [
            'requested_at', 'url', 'method', 'status_code', 'amount', 'success', 'reference_date', 'headers',
            'duration', 'customer_id', 'retry_of_id',
        ]
        content_type = ContentType.objects.get_for_model(ApiRequest)
        with self.settings(PARQUET_ARCHIVE_COLUMNS=spec):
            page = ArchivePolicyForm(initial={'content_type': content_type.pk, 'columns': ['url']})
            creation = ArchivePolicyForm(data=self._form_data(columns=['url']))
            self.assertTrue(creation.is_valid(), creation.errors)
            policy = creation.save()
            edition = ArchivePolicyForm(instance=policy, data=self._form_data(columns=['body'], keep_for=6))
            self.assertTrue(edition.is_valid(), edition.errors)
            edition.save()

        for form in (page, creation, edition):
            self.assertTrue(form.fields['columns'].disabled)
            self.assertEqual(self._choices(form, 'columns'), declared)
            self.assertEqual(form.initial['columns'], declared)
            self.assertIn('Declared in PARQUET_ARCHIVE_COLUMNS', form.fields['columns'].help_text)
        self.assertEqual(page['columns'].as_widget().count(' selected'), len(declared))
        self.assertEqual(policy.config['filter']['keep_for'], 6)
        self.assertEqual(list(policy.config['schema']), ['id', *declared])

    @parameterized.expand([
        ('with_an_unsupported_field', {'fields': '__all__'}),
        ('with_only_the_primary_key', {'fields': ['id']}),
        ('with_a_field_out_of_the_model', {'fields': ['id', 'gone']}),
    ])
    def test_policy_stopped_by_the_declared_columns_can_still_be_deactivated(self, _, spec):
        policy = create_policy()
        with self.settings(PARQUET_ARCHIVE_COLUMNS={'example.apirequest': spec}):
            form = ArchivePolicyForm(instance=policy, data=self._form_data(active=False))

            self.assertTrue(form.is_valid(), form.errors)
            form.save()

        policy.refresh_from_db()
        self.assertFalse(policy.active)

    @override_settings(PARQUET_ARCHIVE_COLUMNS=SAVED_COLUMNS)
    def test_columns_are_selected_in_the_form_when_the_settings_only_exclude(self):
        form = ArchivePolicyForm(instance=create_policy(), data=self._form_data(columns=['url']))

        self.assertTrue(form.is_valid(), form.errors)
        self.assertFalse(form.fields['columns'].disabled)
        self.assertNotIn('PARQUET_ARCHIVE_COLUMNS', form.fields['columns'].help_text)
        self.assertEqual(list(form.save().config['schema']), ['id', 'requested_at', 'url'])
