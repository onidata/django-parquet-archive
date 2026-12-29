from django.apps import AppConfig
from django.utils.translation import gettext_lazy as _


class ParquetArchiveConfig(AppConfig):
    name = 'parquet_archive'
    verbose_name = _('Parquet archive')
    # NOTE: Fixed so the migrations do not depend on the DEFAULT_AUTO_FIELD of each project
    default_auto_field = 'django.db.models.BigAutoField'

    def ready(self):
        from parquet_archive import checks  # noqa: F401
