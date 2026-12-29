from unittest import skipUnless

from dateutil.relativedelta import relativedelta

from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from parquet_archive.archive import archive_tables, index_files
from parquet_archive.conf import get_storage
from parquet_archive.models import ArchiveFile
from parquet_archive.query import ArchiveFolder, S3Boto3Storage
from tests.base import create_policy
from tests.example.models import ApiRequest


@skipUnless(S3Boto3Storage, 'the s3 extra is not installed')
class S3Test(TestCase):
    """Against an S3 server, since polars reads the bucket without boto3."""

    def setUp(self):
        from moto.server import ThreadedMotoServer

        server = ThreadedMotoServer(ip_address='127.0.0.1', port=0)
        server.start()
        self.addCleanup(server.stop)
        host, port = server.get_host_and_port()
        storage_settings = self.settings(
            STORAGES={
                **settings.STORAGES,
                'parquet_archive_s3': {
                    'BACKEND': 'storages.backends.s3boto3.S3Boto3Storage',
                    'OPTIONS': {
                        'bucket_name': 'archive',
                        'location': 'tables',
                        'access_key': 'test',
                        'secret_key': 'test',
                        'region_name': 'us-east-1',
                        'endpoint_url': f'http://{host}:{port}',
                    },
                },
            },
            PARQUET_ARCHIVE_STORAGE='parquet_archive_s3',
        )
        storage_settings.enable()
        self.addCleanup(storage_settings.disable)
        get_storage().connection.create_bucket(Bucket='archive')

    def test_archives_indexes_and_reads_from_the_bucket(self):
        create_policy()
        now = timezone.now()
        requests = [
            ApiRequest.objects.create(requested_at=now - relativedelta(months=age), url=f'https://example.com/{age}')
            for age in (1, 4, 5, 6)
        ]
        recent, *archived = [request.pk for request in requests]

        archive_tables()

        self.assertEqual(list(ApiRequest.objects.values_list('pk', flat=True)), [recent])
        self.assertTrue(ArchiveFolder(ApiRequest).is_s3)
        files = list(ArchiveFile.objects.order_by('path').values_list('path', 'rows', 'min_date', 'max_date'))
        self.assertCountEqual([rows for _, rows, _, _ in files], [2, 1])

        ArchiveFile.objects.all().delete()
        index_files()

        self.assertEqual(
            list(ArchiveFile.objects.order_by('path').values_list('path', 'rows', 'min_date', 'max_date')), files
        )

        self.client.force_login(get_user_model().objects.create_superuser('admin'))
        url = reverse('admin:example_apirequest_changelist')
        changelist = self.client.get(url, {'data_source': 'archive'}).context['cl']
        self.assertEqual([row.pk for row in changelist.result_list], archived)

        response = self.client.get(changelist.url_for_result(changelist.result_list[0]))
        self.assertContains(response, 'https://example.com/4')
