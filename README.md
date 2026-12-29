# django-parquet-archive

[![PyPI](https://img.shields.io/pypi/v/django-parquet-archive?logo=pypi&logoColor=white)](https://pypi.org/project/django-parquet-archive/)
[![Python](https://img.shields.io/pypi/pyversions/django-parquet-archive?logo=python&logoColor=white)](https://pypi.org/project/django-parquet-archive/)
[![Django](https://img.shields.io/pypi/frameworkversions/django/django-parquet-archive?logo=django&logoColor=white&label=django)](https://pypi.org/project/django-parquet-archive/)
[![CI](https://github.com/onidata/django-parquet-archive/actions/workflows/ci.yml/badge.svg)](https://github.com/onidata/django-parquet-archive/actions/workflows/ci.yml)
[![License](https://img.shields.io/pypi/l/django-parquet-archive)](LICENSE)

Archive old rows of Django tables: they are written to parquet files (S3 or
any Django storage) and deleted from the database. Tables are configured in
the admin, and the archived rows can be browsed in the model's own changelist.

The archive runs as a celery task.

## Supported versions

| Django | Python       |
|--------|--------------|
| 5.2    | 3.10 to 3.14 |
| 6.0    | 3.12 to 3.14 |
| 6.1    | 3.12 to 3.14 |

## Installation

```bash
pip install "django-parquet-archive[s3]"
```

The `s3` extra installs `django-storages[s3]`. Without it the library works
with any Django storage, but reads the parquet files by downloading them
through the storage instead of querying the bucket directly.

## Configuration

```python
INSTALLED_APPS = [
    # ...
    'parquet_archive',
]

# A STORAGES alias (default 'default') or the import path of a storage object of the project
PARQUET_ARCHIVE_STORAGE = 'parquet_archive'
STORAGES['parquet_archive'] = {
    'BACKEND': 'storages.backends.s3boto3.S3Boto3Storage',
    'OPTIONS': {'bucket_name': 'my-archive-bucket'},
}

# Optional: files an admin page with a search or other filters reads at most (default 200), but files whose periods
# overlap are read together
PARQUET_ARCHIVE_MAX_FILES = 200
```

Schedule it with celery beat (the queue and the frequency are up to the project):

```python
CELERY_BEAT_SCHEDULE = {
    'Archive old table rows': {
        'task': 'parquet_archive.archive_tables',
        'schedule': crontab(day_of_month='5', hour='0', minute='0'),
    },
}
```

Then run `python manage.py migrate parquet_archive`.

The run logs its progress in the logger `parquet_archive.archive`, at level
`INFO`. The admin shows when the last run of each table started and when the
last one without error ended: a start newer than the end means that the last
run failed or is still going.

## Archived tables

Each table is an `ArchivePolicy`, created in the admin under
*Parquet archive → Archive policies*. The form lists the fields of the chosen
model:

- **Date fields**: a row is archived when any of them is older than the
  configured age. Includes fields of direct FKs (e.g. `order__cancelled_at`).
- **Keep for**: age in days, months or years.
- **Ordering**: the order of the rows in the files. A date field of the model
  itself that is not null (e.g. `-requested_at`) becomes the **index field**:
  the admin reads only the files of each page (see *Browsing in the admin*).
- **Saved columns**: the parquet columns. The primary key and the ordering
  field are always saved. Fields with `from_db_value` (encrypted fields, custom
  value objects...) are not offered: an encrypted value would be archived
  decrypted.

Only superusers create, change, delete or run policies, because they define
which rows are deleted from the database. The history of the admin records what
each save changed.

The form rejects models that other models reference with `CASCADE`, `PROTECT`
or `RESTRICT`, or that have a `ManyToMany`: deleting the archived rows would
delete related rows that are not archived, or would fail.

To create the initial policies with a migration in the project:

```python
def create_policies(apps, schema_editor):
    ContentType = apps.get_model('contenttypes', 'ContentType')
    ArchivePolicy = apps.get_model('parquet_archive', 'ArchivePolicy')
    content_type, _ = ContentType.objects.get_or_create(app_label='core', model='apirequest')
    ArchivePolicy.objects.get_or_create(content_type=content_type, defaults={'config': {
        'rows_per_file': 3000,
        'filter': {'fields': ['requested_at'], 'keep_for': 3, 'unit': 'months'},
        'ordering': ['-requested_at'],
        'schema': {'id': 'String', 'requested_at': 'Datetime', 'status_code': 'Int64'},
    }})


class Migration(migrations.Migration):
    dependencies = [('parquet_archive', '0001_initial')]
    operations = [migrations.RunPython(create_policies, migrations.RunPython.noop)]
```

The keys of `schema` are the saved columns, including the primary key and the
ordering field. The types are `String`, `Int64`, `Float64`, `Boolean`, `Date`,
`Datetime`, `Duration`, `Json` (written as text) and
`Decimal(precision,scale)`.

Each file has up to `rows_per_file` rows, which are deleted from the database
by their primary keys right after it is written. A file is closed earlier when
the texts of its rows (`TextField` and `JSONField`) pass 64 MiB. If a run fails
halfway, the next one picks up what is left without duplicating the archive. The
exception is a run that stops between writing a file and deleting its rows, when
the process is killed or the delete fails: they are archived again. The file is
not removed, since it may be the only copy of the rows, and after a failed delete
the log has its path. Do not call `archive_tables` inside a transaction, which
could bring back rows that are already in a file. The delete of each file is a
transaction, so a custom `delete()` of the queryset cannot use `durable=True`.

The rows are read again when their file is written: one that was deleted or left
the filter during the run is not archived, and one that was changed is archived
with its new texts and with the other values from the start of the run. When the
filter follows a relation back to the table itself (e.g. `parent__created_at`),
only the deleted ones are left out.

Files are stored as `<lowercase model name>/<UTC timestamp>_<uuid>.parquet`.

## Columns declared in the code

The columns can also be declared in the settings, so that a field added, renamed
or removed is decided once for every database the project runs on:

```python
PARQUET_ARCHIVE_COLUMNS = {
    # Every field of the model less the excluded ones: a new field is archived
    'core.apirequest': {'fields': '__all__', 'exclude': ['document']},
    # A list: a new field fails the checks until it is in fields or in exclude
    'core.webhook': {
        'fields': ['id', 'sent_at', 'status', 'customer'],
        'exclude': ['payload'],
        'filter': ['sent_at'],
        'ordering': ['-sent_at'],
    },
    # Without fields: the saved columns of the policy less the excluded ones
    'core.entry': {'exclude': ['created_at', 'updated_at']},
    # The policies of the models without an entry of their own
    '*': {'fields': '__all__'},
}
```

The key is `app_label.model` in lowercase, or `'*'` for the models without an
entry of their own (the two are not merged). What an entry declares replaces the
saved policy, and the rest (always the age, `rows_per_file` and `active`) stays
as saved in the admin:

- `fields`: `'__all__'` or a list of fields, by name or column name (`customer`
  or `customer_id`). The form of the policy shows these columns as read-only;
- `exclude`: fields left out of the files, whose values are deleted with the
  rows. A field cannot be in both lists, the primary key cannot be excluded, and
  without the date field of the ordering the table has no index field;
- `filter`: date fields, as in the form (e.g. `order__cancelled_at`);
- `ordering`: as in the form. Neither it nor `filter` takes a path through a
  relation with many rows, which would repeat the archived rows;
- `ignore_db_columns`: columns of the table that are not in the model (e.g.
  created outside Django) and may be deleted without being archived. Not taken
  by `'*'`.

| Entry of the model | Columns archived | A field added to the model |
|---|---|---|
| none (and no `'*'`) | the saved columns | stops the policy until someone selects it in the admin of every database |
| `exclude` only | the saved columns less `exclude` | the same, or until it is in `exclude` |
| `fields` (a list) | `fields` | fails the checks before the deploy |
| `fields: '__all__'` | every field less `exclude` | is archived with no decision, even a sensitive one |

The system checks stop `makemigrations`, `migrate` and the test runner when a
key is not a model (`parquet_archive.E002`), an entry does not match its model
(`E003`), `ignore_db_columns` is in `'*'` (`E004`) or the format is wrong
(`E005`). A key of an app that is not installed is only a warning (`W002`), for
settings shared by projects that install different apps. When the checks are
skipped (e.g. `call_command('migrate')`), the archive still stops the policy whose
entry is wrong, but a wrong key (e.g. `example.ApiRequest`, which has to be in
lowercase) is ignored and its table is archived without the entry.

## Changes in the model

A policy never changes by itself. A field whose type widens (a `DecimalField`
with no fewer integer digits nor decimal places, a `DateField` that becomes a
`DateTimeField`, an integer field that becomes text) is archived with its new
type, and the task logs the columns whose type differs from the saved one.

Any other change stops the archive of that table until the code or the policy is
fixed:

- a field of the model that is neither saved nor excluded, e.g. added after the
  policy was saved;
- a column of the table that is not in the model, e.g. the code that removes a
  field deployed before its migration, unless it is in `ignore_db_columns`;
- a field of the filter or of the ordering no longer in the model, or a field of
  the filter that is no longer a date;
- a field whose type the archive does not support;
- a relation from another model with `CASCADE`, `PROTECT` or `RESTRICT`, or a
  `ManyToMany`;
- in databases other than PostgreSQL, a saved column whose field narrowed its
  type (e.g. a decimal with fewer places), since some backends cut the values
  when reading them;
- a value that would change in the file type, e.g. a decimal with more places
  than the field, because a migration was not applied or was reverted. The error
  names the columns and not the values.

A renamed field is a saved column that left and a new field, so it also stops the
policy. A saved column that left both the model and the table is skipped, with a
line in the log, and so is the policy of a model removed from the project.

Most of them are fixed by declaring the columns in `PARQUET_ARCHIVE_COLUMNS`.
Saving the policy again in the admin updates its types but keeps its columns: a
new field is only archived if someone selects it.

The other tables are still archived, and the task fails at the end with an
`ArchiveError` that lists the ones that were not (a celery soft time limit stops
the whole run instead). The database check `parquet_archive.W001` warns about
them in `migrate`, in the test runner and in `manage.py check --database
default`.

## Index of the archive files

The admin lists the archive from an index in the database (`ArchiveFile`), with
the rows of each file and the first and last value of the index field. The
archive task registers the files it writes, and the task
`parquet_archive.index_files` registers the ones written before the index existed
or by another process, and removes the ones no longer in the storage.

The admin queues that task by itself (a celery worker is needed) when it lists a
table that was never indexed or whose ordering changed, with a warning that the
listing may be missing files for a few minutes. It can also be run by the action
*Index the archive files of the selected tables* of the policies, or scheduled.
Both tasks take `model_names`, a list of lowercase model names (e.g.
`['apirequest']`), to run only the policies of those tables.

A file that cannot be read is skipped with an error in the log. Files without the
index field (written before it was saved) are left out of the listing, with a
warning. A file removed from the storage stays in the index until the next
indexing, and the pages that read it show an error message.

## Browsing in the admin

```python
from parquet_archive.admin import ArchiveAdminMixin


class ApiRequestAdmin(ArchiveAdminMixin, admin.ModelAdmin):
    ...
```

The mixin adds the **Data source** filter (Database / Archive). In the
archive, the changelist reads the parquet files and keeps `list_display`,
pagination, column sorting, field filters (FKs included) and search. The
link of each row opens a read-only detail page.

Disabled in the archive: actions, custom filters (`SimpleListFilter`),
facets, `date_hierarchy`, `list_editable` and the `paginator` of the
`ModelAdmin`. Filters and search fields that do not exist in the parquet files
are ignored with a warning on the page. Text is sorted by the code of its
characters, which may differ from the collation of the database.

**The archive does not go through `get_queryset` nor `get_search_results`.** An
admin that limits there the rows of each user shows every archived row to whoever
can view the model, and a `list_display` method that reads an annotation needs a
default (e.g. `getattr(obj, 'total', None)`). The detail page follows
`has_view_permission(request, obj)` and the `exclude` of the admin, but not its
`fields`, `fieldsets` nor form: a field to hide goes in `exclude`. The object is
no longer in the table: the page is refused when a permission looks it up there,
or when a permission or `get_exclude` follows a relation deleted since.

Files written before a field changed type are still read, with the values
converted to the current type (dates and datetimes in the project time zone). A
value that does not convert (e.g. `abc` in a field that is now an integer) is
shown as it is in the file, or left empty in the list when the field cannot show
it. The detail shows these values, and also the columns of fields removed from
the model. The list has the columns of the newest file: the ones added to the
policy later are empty in older files.

In tables with an index field, each page reads only the files it needs:

- the filter of the index field lists the months, and the days of the month
  shown, that the files cover, up to ten years ahead;
- without other filters, search or ordering by another column, the count comes
  from the index and each page reads only its files, in any period;
- otherwise the page reads the files of the period. When they are more than
  `PARQUET_ARCHIVE_MAX_FILES`, it shows the rows of the most recent ones, with a
  link to continue before them.

Tables without an index field read every file on every page.

## Translations

The admin texts are in English, with a Brazilian Portuguese (`pt_BR`)
translation included.

## Development

```bash
uv sync
uv run pytest
# Minimum supported Django version
uv run --with 'django~=5.2.0' pytest
# With the S3 test (the server runs in the test) and in a local PostgreSQL
TEST_POSTGRES_HOST=localhost uv run --extra s3 --group integration pytest
```

### Releasing

Bump `version` in `pyproject.toml` and publish a GitHub release with the
`v<version>` tag: the `publish` workflow sends it to PyPI.

## License

[BSD-3-Clause](LICENSE).
