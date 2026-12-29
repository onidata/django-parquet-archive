from celery import shared_task

from parquet_archive.archive import archive_tables, index_files


@shared_task(name='parquet_archive.archive_tables')
def archive_tables_task(model_names=None):
    archive_tables(model_names)


@shared_task(name='parquet_archive.index_files')
def index_files_task(model_names=None):
    index_files(model_names)
