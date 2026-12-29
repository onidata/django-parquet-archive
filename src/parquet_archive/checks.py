from django.apps import apps
from django.conf import settings
from django.core.checks import Error, Info, Tags, Warning, register
from django.db import DatabaseError, transaction

from parquet_archive.models import (
    BLOCKING_RELATIONS, WILDCARD_IGNORED_COLUMNS, ArchivePolicy, spec_format_problems, spec_problems
)


HINT = (
    'Declare the columns of the model in PARQUET_ARCHIVE_COLUMNS: "fields" archives them and "exclude" leaves them '
    'out, "filter" and "ordering" replace the saved ones, and "ignore_db_columns" takes the columns of the table that '
    'are not in the model. Or deactivate the policy. Saving it again in the admin updates the saved types but keeps '
    'the saved columns, so a new field stays out.'
)
REMOVED_MODEL_HINT = (
    'When the model was renamed, keep the policy: the migrate that renames it also renames its content type, which '
    'the policy follows. When it was removed, deactivate or delete the policy.'
)
RELATIONS_HINT = (
    'Saving the archive policy again does not fix it: archive the model that holds the related rows instead (e.g. the '
    'child of a multi-table inheritance) or deactivate the policy. Changing the relation to on_delete=SET_NULL does '
    'not fix it either: the related rows would lose the link to the archived rows, with no record of it.'
)


def problem_hint(problem):
    return RELATIONS_HINT if problem.startswith(BLOCKING_RELATIONS) else HINT


@register(Tags.database)
def check_archive_policies(app_configs=None, databases=None, **kwargs):
    """Active policies that the archive does not run. Only warnings, since an error would stop the migrate."""
    labels = None if app_configs is None else {app_config.label for app_config in app_configs}
    warnings = []
    for database in databases or []:
        try:
            # NOTE: The savepoint keeps an outer transaction usable on PostgreSQL after the error
            with transaction.atomic(using=database):
                # NOTE: Only these columns, or the policy table of an older version, which has fewer, would look missing
                policies = list(
                    ArchivePolicy.objects.using(database).filter(active=True).select_related('content_type').only(
                        'config', 'content_type__app_label', 'content_type__model'
                    )
                )
        except DatabaseError:
            # Before the first migrate, or in a database without the app
            continue
        for policy in policies:
            # The app of the model, and not parquet_archive
            if labels is not None and policy.content_type.app_label not in labels:
                continue
            if policy.content_type.model_class() is None:
                warnings.append(Info(
                    'The archive policy is skipped: its model is no longer in the project.',
                    hint=REMOVED_MODEL_HINT, obj=policy, id='parquet_archive.I001',
                ))
                continue
            try:
                problems = policy.model_problems()
            # e.g. a configuration created by a migration without a key
            except Exception as error:
                problems = [f'its configuration could not be read ({type(error).__name__}: {error})']
            warnings += [
                Warning(
                    f'The archive policy cannot run: {problem}.', hint=problem_hint(problem), obj=policy,
                    id='parquet_archive.W001',
                )
                for problem in problems
            ]
    return warnings


@register()
def check_column_specs(app_configs=None, **kwargs):
    specs = getattr(settings, 'PARQUET_ARCHIVE_COLUMNS', {})
    if not isinstance(specs, dict):
        return [Error(
            'PARQUET_ARCHIVE_COLUMNS is not a dict of column specs by "app_label.model" or "*".',
            id='parquet_archive.E005',
        )]
    errors = []
    for label, spec in specs.items():
        if not isinstance(label, str):
            errors.append(Error(
                f'PARQUET_ARCHIVE_COLUMNS[{label!r}] is malformed: the key is not a text like "app_label.model" or '
                '"*".',
                id='parquet_archive.E005',
            ))
            continue
        malformed = spec_format_problems(spec)
        if malformed:
            errors += [
                Error(f'PARQUET_ARCHIVE_COLUMNS["{label}"] is malformed: {problem}.', id='parquet_archive.E005')
                for problem in malformed
            ]
            continue
        if label == '*':
            if spec.get('ignore_db_columns'):
                errors.append(Error(f'{WILDCARD_IGNORED_COLUMNS}.', id='parquet_archive.E004'))
            # Django only takes a field named id as the primary key, and one with another name stops its policy
            if 'id' in spec.get('exclude', []):
                errors.append(Error(
                    'The column spec of * excludes id, the primary key of every model with a field of that name, which '
                    'the archive always saves.',
                    id='parquet_archive.E003',
                ))
            continue
        try:
            model = apps.get_model(label)
        except (LookupError, ValueError):
            app_label = label.split('.')[0]
            # NOTE: Settings shared by projects may name apps that only some of them install, and an error would stop
            # the migrate of the others. An installed app written with other capitals is still an error
            installed = {config.label.lower() for config in apps.get_app_configs()}
            if label.count('.') == 1 and app_label.lower() not in installed:
                errors.append(Warning(
                    f'{label} in PARQUET_ARCHIVE_COLUMNS is skipped: no installed app has the label {app_label}.',
                    hint='Expected if projects that share the settings install the app, otherwise fix the label.',
                    id='parquet_archive.W002',
                ))
            else:
                errors.append(Error(f'{label} in PARQUET_ARCHIVE_COLUMNS is not a model.', id='parquet_archive.E002'))
            continue
        # NOTE: apps.get_model ignores the case of the model name, and get_column_spec does not
        found = f'{model._meta.app_label}.{model._meta.model_name}'
        if label != found:
            errors.append(Error(
                f'{label} in PARQUET_ARCHIVE_COLUMNS is not found by the archive, which looks up {found} (as in '
                'ContentType).',
                id='parquet_archive.E002',
            ))
            continue
        errors += [
            Error(f'The column spec of {label} does not match the model: {problem}.', id='parquet_archive.E003')
            for problem in spec_problems(model, spec)
        ]
    return errors
