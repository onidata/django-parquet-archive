from django.core.checks import Tags, Warning, register
from django.db import DatabaseError, transaction


HINT = 'Save the archive policy again in the admin, which builds it from the current fields, or deactivate it.'


@register(Tags.database)
def check_archive_policies(app_configs=None, databases=None, **kwargs):
    """
    Active archive policies that no longer match their models (see
    ArchivePolicy.model_problems), whose tables are not archived. As a
    database check it runs in migrate, before the migrations, in the test
    runner and in check --database. It only warns: an error would stop
    migrate.
    """
    from parquet_archive.models import ArchivePolicy

    labels = None if app_configs is None else {app_config.label for app_config in app_configs}
    warnings = []
    for database in databases or []:
        try:
            # NOTE: The savepoint keeps a transaction around the check usable on PostgreSQL after the error
            with transaction.atomic(using=database):
                policies = list(
                    ArchivePolicy.objects.using(database).filter(active=True).select_related('content_type')
                )
        except DatabaseError:
            # NOTE: Before the first migrate, or in a database without the app, the table does not exist
            continue
        for policy in policies:
            # NOTE: check <app_label> only checks the policies of the models of those apps
            if labels is not None and policy.content_type.app_label not in labels:
                continue
            try:
                problems = policy.model_problems()
            # NOTE: e.g. a configuration created by a migration without a key
            except Exception as error:
                problems = [f'its configuration could not be read ({type(error).__name__}: {error})']
            warnings += [
                Warning(f'The archive policy cannot run: {problem}.', hint=HINT, obj=policy, id='parquet_archive.W001')
                for problem in problems
            ]
    return warnings
