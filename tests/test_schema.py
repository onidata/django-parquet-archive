from datetime import date, datetime, timezone as dt_timezone
from unittest import skipUnless
from unittest.mock import patch

import polars as pl

from parameterized import parameterized

from django.contrib.contenttypes.fields import GenericForeignKey, GenericRelation
from django.core.management import call_command
from django.db import models
from django.test import SimpleTestCase, TestCase
from django.test.utils import isolate_apps
from django.utils import timezone

from parquet_archive.models import orphan_columns
from parquet_archive.schema import (
    TIMESTAMPED_FILE_REGEX, date_field_paths, day_of, index_value, model_folder, new_parquet_path,
    polars_type_for_field, reads_own_table, relations_blocking_delete, repeats_rows, sort_newest_first, start_of_day,
    to_polars_schema, widens
)
from tests.example.models import ApiRequest, Customer, Order


class PolarsTypeForFieldTest(SimpleTestCase):

    def test_maps_supported_fields(self):
        expected = {
            'id': 'String',
            'requested_at': 'Datetime',
            'url': 'String',
            'status_code': 'Int64',
            'amount': 'Decimal(14,2)',
            'success': 'Boolean',
            'reference_date': 'Date',
            'headers': 'Json',
            'duration': 'Duration',
            'customer': 'Int64',
            'retry_of': 'String',
        }
        for field_name, type_name in expected.items():
            with self.subTest(field=field_name):
                self.assertEqual(polars_type_for_field(ApiRequest._meta.get_field(field_name)), type_name)

    @parameterized.expand([
        (models.SlugField, 'String', pl.String),
        (models.GenericIPAddressField, 'String', pl.String),
        (models.FileField, 'String', pl.String),
        (models.BigAutoField, 'Int64', pl.Int64),
        (models.SmallAutoField, 'Int64', pl.Int64),
        (models.BigIntegerField, 'Int64', pl.Int64),
        (models.SmallIntegerField, 'Int64', pl.Int64),
        (models.PositiveIntegerField, 'Int64', pl.Int64),
        (models.PositiveBigIntegerField, 'Int64', pl.Int64),
        (models.PositiveSmallIntegerField, 'Int64', pl.Int64),
        (models.FloatField, 'Float64', pl.Float64),
    ])
    def test_maps_the_other_fields_of_django(self, field_class, type_name, dtype):
        self.assertEqual(polars_type_for_field(field_class(primary_key=True)), type_name)
        self.assertEqual(to_polars_schema({'a': type_name}), {'a': dtype})

    def test_json_is_written_as_text_and_duration_as_duration(self):
        self.assertEqual(polars_type_for_field(ApiRequest._meta.get_field('headers')), 'Json')
        self.assertEqual(polars_type_for_field(ApiRequest._meta.get_field('duration')), 'Duration')

    @parameterized.expand([
        (models.DecimalField(max_digits=38, decimal_places=2), 'Decimal(38,2)'),
        (models.DecimalField(max_digits=39, decimal_places=2), None),
        (models.DecimalField(), None),
        (models.GeneratedField(
            expression=models.F('amount') * 2, output_field=models.DecimalField(max_digits=12, decimal_places=2),
            db_persist=True
        ), 'Decimal(12,2)'),
    ])
    def test_decimal(self, field, type_name):
        self.assertEqual(polars_type_for_field(field), type_name)

    def test_does_not_support_other_fields_with_from_db_value(self):
        self.assertIsNone(polars_type_for_field(ApiRequest._meta.get_field('external_code')))


class SchemaTest(SimpleTestCase):

    def test_converts_saved_schema_to_polars_types(self):
        schema = to_polars_schema({
            'id': 'String', 'amount': 'Decimal(14,2)', 'at': 'Datetime', 'headers': 'Json', 'duration': 'Duration'
        })

        self.assertEqual(schema, {
            'id': pl.String,
            'amount': pl.Decimal(precision=14, scale=2),
            'at': pl.Datetime,
            'headers': pl.String,
            'duration': pl.Duration(time_unit='us'),
        })

    def test_file_name_starts_with_the_timestamp(self):
        folder, file = new_parquet_path('apirequest').split('/')

        self.assertEqual(folder, 'apirequest')
        self.assertRegex(file, TIMESTAMPED_FILE_REGEX)
        self.assertTrue(file.endswith('.parquet'))

    def test_sorts_timestamped_files_newest_first_and_then_the_others(self):
        files = [
            'b1c2.parquet', '20260101T000000_x.parquet', 'a9f8.parquet', '20260926T120000_y.parquet',
        ]

        self.assertEqual(sort_newest_first(iter(files)), [
            '20260926T120000_y.parquet', '20260101T000000_x.parquet', 'a9f8.parquet', 'b1c2.parquet',
        ])

    def test_sorts_by_file_name_regardless_of_the_day_subfolder(self):
        files = [
            'date=2026-09-01/20260101T000000_x.parquet', 'a9f8.parquet', 'date=2025-01-01/20260926T120000_y.parquet',
        ]

        expected = [
            'date=2025-01-01/20260926T120000_y.parquet', 'date=2026-09-01/20260101T000000_x.parquet', 'a9f8.parquet',
        ]
        self.assertEqual(sort_newest_first(files), expected)

    @parameterized.expand([
        ('date', date(2026, 6, 28), date(2026, 6, 28)),
        ('datetime_in_project_time_zone', datetime(2026, 6, 28, 1, 30, tzinfo=dt_timezone.utc), date(2026, 6, 27)),
        ('naive_datetime', datetime(2026, 6, 28, 1, 30), date(2026, 6, 28))]
    )
    def test_day_of(self, _, value, day):
        self.assertEqual(day_of(value), day)

    def test_day_uses_project_time_zone_and_not_the_active_one(self):
        with timezone.override('UTC'):
            day = day_of(datetime(2026, 6, 28, 1, 30, tzinfo=dt_timezone.utc))

        self.assertEqual(day, date(2026, 6, 27))

    @parameterized.expand([
        ('date_becomes_midnight_in_project_time_zone', date(2026, 6, 28),
         datetime(2026, 6, 28, 3, tzinfo=dt_timezone.utc)),
        ('datetime_stays', datetime(2026, 6, 28, 1, 30, tzinfo=dt_timezone.utc),
         datetime(2026, 6, 28, 1, 30, tzinfo=dt_timezone.utc)),
        ('none', None, None)]
    )
    def test_index_value(self, _, value, expected):
        self.assertEqual(index_value(value), expected)

    def test_index_value_without_time_zone_support_is_naive(self):
        with self.settings(USE_TZ=False):
            self.assertEqual(index_value(date(2026, 6, 28)), datetime(2026, 6, 28))

    def test_start_of_day_uses_project_time_zone_and_not_the_active_one(self):
        with timezone.override('UTC'):
            self.assertEqual(start_of_day(date(2026, 6, 28)), datetime(2026, 6, 28, 3, tzinfo=dt_timezone.utc))

    @parameterized.expand([
        ('many_to_many', Order, 'tags__name', True),
        ('reverse_foreign_key', Customer, 'requests__method', True),
        ('foreign_key', ApiRequest, 'customer__name', False),
    ])
    def test_path_that_repeats_the_rows(self, _, model, path, repeats):
        self.assertIs(repeats_rows(model, path), repeats)

    @isolate_apps('tests.example')
    def test_path_that_goes_back_to_the_table_of_the_model(self):
        class Batch(models.Model):
            last_node = models.ForeignKey('Node', on_delete=models.SET_NULL, null=True)
            closed_at = models.DateTimeField()

            class Meta:
                app_label = 'example'

        class Node(models.Model):
            created_at = models.DateTimeField()
            parent = models.ForeignKey('self', on_delete=models.SET_NULL, null=True)
            origin = models.ForeignKey('NodeProxy', on_delete=models.SET_NULL, null=True)
            batch = models.ForeignKey(Batch, on_delete=models.SET_NULL, null=True)

            class Meta:
                app_label = 'example'

        class NodeProxy(Node):
            class Meta:
                app_label = 'example'
                proxy = True

        class Leaf(Node):
            class Meta:
                app_label = 'example'

        for model, path, expected in (
            (Node, 'created_at', False),
            (Node, 'batch__closed_at', False),
            (Node, 'parent__created_at', True),
            (Node, 'origin__created_at', True),
            (Node, 'batch__last_node__created_at', True),
            (NodeProxy, 'parent__created_at', True),
            (Leaf, 'node_ptr__created_at', False),
            (Leaf, 'parent__created_at', True),
        ):
            with self.subTest(model=model.__name__, path=path):
                self.assertIs(reads_own_table(model, path), expected)

    def test_model_folder_is_the_lowercase_class_name(self):
        self.assertEqual(model_folder(ApiRequest), 'apirequest')

    def test_date_paths_include_direct_fks(self):
        paths = [path for path, _ in date_field_paths(ApiRequest)]

        self.assertEqual(
            paths,
            ['requested_at', 'reference_date', 'customer__registered_at', 'retry_of__requested_at',
             'retry_of__reference_date']
        )


class WidensTest(SimpleTestCase):

    @parameterized.expand([
        ('same_type', 'Datetime', 'Datetime'),
        ('same_decimal_with_spaces', 'Decimal(14, 2)', 'Decimal(14,2)'),
        ('decimal_with_more_integer_digits', 'Decimal(14,2)', 'Decimal(18,2)'),
        ('decimal_with_more_places', 'Decimal(14,2)', 'Decimal(15,3)'),
        ('date_as_datetime', 'Date', 'Datetime'),
        ('integer_as_text', 'Int64', 'String'),
    ])
    def test_widens(self, _, saved, current):
        self.assertTrue(widens(saved, current))

    @parameterized.expand([
        ('decimal_with_fewer_integer_digits', 'Decimal(15,2)', 'Decimal(14,2)'),
        ('decimal_with_fewer_places', 'Decimal(14,3)', 'Decimal(14,2)'),
        ('decimal_with_more_places_and_fewer_integer_digits', 'Decimal(14,2)', 'Decimal(14,4)'),
        ('datetime_as_date', 'Datetime', 'Date'),
        ('decimal_as_integer', 'Decimal(14,2)', 'Int64'),
        ('float_as_integer', 'Float64', 'Int64'),
        ('float_as_decimal', 'Float64', 'Decimal(38,10)'),
        ('integer_as_decimal', 'Int64', 'Decimal(38,0)'),
        ('text_as_integer', 'String', 'Int64'),
        ('text_as_json', 'String', 'Json'),
        ('json_as_text', 'Json', 'String'),
        ('duration_as_integer', 'Duration', 'Int64'),
    ])
    def test_does_not_widen(self, _, saved, current):
        self.assertFalse(widens(saved, current))


class RelationsBlockingDeleteTest(SimpleTestCase):

    def test_set_null_does_not_block_the_delete(self):
        self.assertEqual(relations_blocking_delete(ApiRequest), [])

    def test_fk_with_protect(self):
        self.assertEqual(relations_blocking_delete(Customer), ['example.ApiRequest.customer (PROTECT)'])

    @skipUnless(hasattr(models, 'DB_CASCADE'), 'on_delete in the database is from Django 6.1')
    def test_fk_with_cascade_in_the_database(self):
        relation = ApiRequest._meta.get_field('customer').remote_field

        with patch.object(relation, 'on_delete', models.DB_CASCADE):
            self.assertEqual(relations_blocking_delete(Customer), ['example.ApiRequest.customer (DB_CASCADE)'])

    def test_fk_with_restrict(self):
        relation = ApiRequest._meta.get_field('customer').remote_field

        with patch.object(relation, 'on_delete', models.RESTRICT):
            self.assertEqual(relations_blocking_delete(Customer), ['example.ApiRequest.customer (RESTRICT)'])

    @isolate_apps('tests.example', 'django.contrib.contenttypes')
    def test_relation_without_reverse_name_and_generic_relation(self):
        class Note(models.Model):
            content_type = models.ForeignKey('contenttypes.ContentType', on_delete=models.CASCADE)
            object_id = models.IntegerField()
            target = GenericForeignKey()

            class Meta:
                app_label = 'example'

        class Invoice(models.Model):
            notes = GenericRelation(Note)

            class Meta:
                app_label = 'example'

        class Line(models.Model):
            invoice = models.ForeignKey(Invoice, on_delete=models.CASCADE, related_name='+')

            class Meta:
                app_label = 'example'

        self.assertEqual(
            sorted(relations_blocking_delete(Invoice)),
            ['example.Line.invoice (CASCADE)', 'example.Note (relation notes)']
        )

    @isolate_apps('tests.example')
    def test_column_with_another_name_than_its_field_is_not_orphan(self):
        class Legacy(models.Model):
            note = models.TextField(db_column='ds_note')

            class Meta:
                app_label = 'example'

        table = Legacy._meta.db_table
        self.assertEqual(orphan_columns(Legacy, [(table, 'id'), (table, 'ds_note'), (table, 'note')], []), ['note'])

    def test_many_to_many_and_cascade_wrapped_like_polymorphic(self):
        self.assertEqual(
            sorted(relations_blocking_delete(Order)),
            ['example.Attachment.order (CASCADE)', 'example.Tag (relation tags)']
        )


class MigrationsTest(TestCase):

    def test_library_migrations_are_up_to_date(self):
        call_command('makemigrations', 'parquet_archive', '--check', '--dry-run', verbosity=0)
