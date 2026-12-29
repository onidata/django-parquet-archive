from django.conf import settings
from django.core.files.storage import storages
from django.utils.module_loading import import_string


def get_storage():
    """Storage of the archive files, by its STORAGES alias or by the import path of a storage object."""
    storage = getattr(settings, 'PARQUET_ARCHIVE_STORAGE', 'default')
    if storage in settings.STORAGES:
        return storages[storage]
    return import_string(storage)


def get_max_files():
    return getattr(settings, 'PARQUET_ARCHIVE_MAX_FILES', 200)


ALL_FIELDS = '__all__'


def get_column_spec(content_type):
    """Entry of PARQUET_ARCHIVE_COLUMNS of the model, or the one of '*', or empty when it has none."""
    specs = getattr(settings, 'PARQUET_ARCHIVE_COLUMNS', {})
    return specs.get(f'{content_type.app_label}.{content_type.model}', specs.get('*')) or {}
