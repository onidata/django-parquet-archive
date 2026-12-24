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

# Optional: files an admin page with a search or other filters reads at most (default 200)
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

The run logs (logger `parquet_archive.archive`, level INFO) when each table
starts and finishes and, at most every 5 minutes, the rows and files so far.
The admin shows when the last run of each table started and when the last run
that finished without error ended: a start newer than the end means that the
last run failed or is still going.

## Archived tables

Each table is an `ArchivePolicy`, created in the admin under
*Parquet archive → Archive policies*. The form lists the fields of the chosen
model:

- **Date fields**: a row is archived when any of them is older than the
  configured age. Includes fields of direct FKs (e.g. `order__cancelled_at`).
- **Keep for**: age in days, months or years.
- **Ordering**: the order of the rows in the files, and the field is always
  saved. Ordering by a date field of the model itself that is not null (e.g.
  `-requested_at`) makes it the **index field**: each file covers a short
  stretch of it, and the admin reads only the files of each page (see
  *Browsing in the admin*). In a policy created by a migration, include the
  field in the `schema`.
- **Saved columns**: the parquet columns. The primary key is always saved.
  JSON is written as text and `DurationField` as a duration. Fields with
  `from_db_value` (encrypted fields, custom value objects...) are not offered:
  the value read from the database is a Python object, and an encrypted
  value would be archived decrypted.

Only superusers create, change, delete or run policies, because they define
which rows are deleted from the database. Other users with the view
permission see the saved policy. Every change made in the admin is recorded
in the admin's own history, with the user and what changed in the
configuration.

The form rejects models that other models reference with `CASCADE`,
`PROTECT` or `RESTRICT`, or that have a `ManyToMany`: deleting the rows after
archiving them would delete data that is not archived, or would fail after
the parquet files were written.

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

The `schema` types are `String`, `Int64`, `Float64`, `Boolean`, `Date`,
`Datetime`, `Duration`, `Json` and `Decimal(precision,scale)`. The keys of
`schema` are the saved columns; each column is archived with the type of its
current field, and the saved types are the ones of the last save (the admin
saves the type it shows for each field in the form).

Each file has up to `rows_per_file` rows, which are deleted from the database
by their primary keys right after the file is written. A file is closed earlier
when the long texts of its rows (`TextField` and `JSONField` columns) pass 64
MiB (`FILE_TEXT_LIMIT`), but never with a single row, since writing a frame of
one row takes much more memory in polars. Those columns are read when the
file is written, so a row that was deleted or left the filter while the run
was going is skipped and not archived, and one that was changed is written
with the new values of those columns. If a run fails halfway, the next one
picks up what is left without duplicating the archive, and nothing that
started to match the filter during the run is deleted without
being in a file.

Files are stored as `<lowercase model name>/<UTC timestamp>_<uuid>.parquet`,
and each one is registered in the index of the archive files right after it
is written.

Each file is read with its own column types, and the files of a page are
joined into a type that fits all of them (for example, the decimal with more
digits, or text), so the files written before a field changed type are still
read. A date column of a field that is now a `DateTimeField` becomes the start
of its day, and a datetime column of a field that is now a `DateField` becomes
its day, both in the project time zone. The admin lists the columns of the
newest file (by the timestamp in the file name): columns added to the policy
later show up, and are empty in older files.

## Changes in the model

A policy never changes by itself. A field whose type widens (a
`DecimalField` with no fewer integer digits nor decimal places, a
`DateField` that becomes a `DateTimeField`, an integer field that becomes
text) is archived with its new type when the archive runs, without changing
the policy: the type of each file is in the file itself, and the task logs at
`INFO` the columns whose type differs from the saved one (the line only shows
up when the project's `LOGGING` sends the `INFO` of `parquet_archive` to a
handler). Before writing each file, the archive checks that no value
changes in the file type (e.g. a decimal with more places than the field, or
a datetime in a `DateField`), which happens when the database columns do not
match the model: a migration not applied yet, or reverted, a column changed by
hand. That table is not archived, with an error that names the columns and
leaves the values out of the log, and the next run archives it once the
database and the model match.

When the saved policy no longer matches its model, that table is not
archived, with an error in the log, and the other tables are still archived:

- a field of the model that is neither a saved column nor excluded in
  `PARQUET_ARCHIVE_COLUMNS` (e.g. added after the policy was saved): its
  values would be deleted without being archived;
- in databases other than PostgreSQL, a saved column whose field narrowed its
  type (e.g. a decimal with fewer places, a `DateTimeField` that becomes a
  `DateField`) or whose type goes into or out of `Json`: the database may
  still have values of the saved type (e.g. a code rollback), and some
  backends change them when reading, before the check above sees them. In
  PostgreSQL only that check stops the table;
- a column of the table that no field of the model maps to (e.g. the code that
  removes a field deployed before its migration, or a column created outside
  Django): its values would be deleted without being archived, unless it is in
  `ignore_db_columns`;
- a field of the filter or of the ordering no longer in the model: declare
  `filter` or `ordering` in the code, or save the policy, where the admin asks
  for another one;
- a field whose type the archive does not support;
- a relation from another model added with `CASCADE`, `PROTECT` or `RESTRICT`,
  or a `ManyToMany`, which the form also rejects: deleting the archived rows
  would delete the related ones without archiving them, or fail.

A saved column that left both the model and the table is skipped, with a line
in the log, and the other columns are archived. A renamed field is a saved
column that left and a new field, so it stops the policy until the new name is
decided. The policy of a model removed from the project is skipped without an
error: in the admin it keeps its configuration and can be deactivated.

Most of them are fixed in the code: declare the columns of the model in
`PARQUET_ARCHIVE_COLUMNS` (see *Columns declared in the code*), and the deploy
fixes the policy in every database. Saving the policy again in the admin
updates the saved types and paths from the current fields but keeps the saved
columns, so it does not decide a field added to the model; selecting the field
there archives it in that database only. The admin history records who saved
it and what changed in the configuration, e.g. `schema.total added:
Decimal(14,2)` or `schema.amount: Decimal(14,2) -> Decimal(18,4)`: the time of
the save, not the deploy since which the files have the type of a widened
field.

The archive task fails at the end with an `ArchiveError` that lists the tables
that were not archived. A celery soft time limit is not the failure of one
table: it stops the run right away. The database system check
`parquet_archive.W001` warns about these policies, without stopping anything,
in `migrate` (before the migrations), in the test runner and in
`manage.py check --database default`.

## Columns declared in the code

`PARQUET_ARCHIVE_COLUMNS` declares the columns of each archived model in the
project settings, so a field added, renamed or removed is decided once, in the
code, for every database the project runs on. The policy saved in the
database keeps the age (`keep_for` and `unit`), `rows_per_file`, `active` and
what the entry does not declare.

```python
PARQUET_ARCHIVE_COLUMNS = {
    # Every field of the model less the excluded ones: a new field is archived
    'core.apirequest': {'fields': '__all__', 'exclude': ['document']},
    # A list: every field must be in fields or in exclude, so a new field fails the checks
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

The key is `app_label.model` in lowercase, as in `ContentType`, or `'*'` for
the policies of the models without an entry of their own (the two are not
merged). Each entry takes:

- `fields`: `'__all__'` or a list of fields, by name or column name (e.g.
  `customer` or `customer_id`), which replaces the saved columns of the
  policy. With a list, every field of the model must be in `fields` or in
  `exclude`, so a field added or renamed fails the checks before the deploy.
  With `'__all__'` a field added to the model is archived with no decision.
  Without `fields`, the saved columns of the policy are archived less the
  excluded ones, and a field in neither stops the policy;
- `exclude`: fields left out of the files, whose values are deleted with the
  rows. The primary key is always saved and cannot be excluded. Excluding the
  date field of the ordering turns off the *Index of the archive files* of the
  model, and the pages of its archive read every file;
- `filter`: date fields, as in the form (e.g. `order__cancelled_at`), that
  replace the saved ones. A path through a relation with many rows (e.g. a
  reverse foreign key) is refused, here and in `ordering`: it would repeat the
  archived rows;
- `ordering`: replaces the saved ordering;
- `ignore_db_columns`: columns of the table that no field of the model maps to
  (e.g. created outside Django) and whose values may be deleted with the rows
  without being archived. Without it a policy whose table has such a column
  stops. Not taken by `'*'`.

The system checks of `PARQUET_ARCHIVE_COLUMNS` run in every command with
checks (`makemigrations`, `migrate`, the test runner) and stop it with an
error: a key that is not a model (`parquet_archive.E002`, also an installed
app written with other capitals), an entry that does not match its model
(`E003`), `ignore_db_columns` in `'*'` (`E004`) and an entry or key that is
not in the format above (`E005`). A key whose app is not installed is only a
warning (`W002`): settings shared by projects that install different apps may
name models of some of them. When the checks are skipped
(e.g. `call_command('migrate')` or a worker started before the migrate), the
archive still stops a policy whose entry does not match its model or is not in
the format, and one that would take `ignore_db_columns` from `'*'`.

### Code or admin: who decides the columns

The columns of a model can be chosen in the admin (the saved columns of the
policy) or declared in the code, and the entry of `PARQUET_ARCHIVE_COLUMNS` of
the model decides which one wins. Each model can use a different mode:

| Entry of the model | Columns archived | The admin | A field added to the model |
|---|---|---|---|
| none (and no `'*'`) | the saved columns | chooses them | stops the policy until someone selects it, in every database |
| `exclude` only | the saved columns less `exclude` | chooses them, but cannot select an excluded field | stops the policy until someone selects it or adds it to `exclude` |
| `fields` (a list) | `fields` | the saved columns are ignored for this model | fails the checks before the deploy, until it is in `fields` or in `exclude` |
| `fields: '__all__'` | every field less `exclude` | the saved columns are ignored for this model | is archived with no decision |

What the code declares replaces the saved configuration of that part only:
`filter` and `ordering` follow the same rule as `fields`, and what the entry
does not declare stays as saved in the admin. In every mode the admin keeps the
age (`keep_for` and `unit`), `rows_per_file`, `active` and the history of who
saved what.

Notes on choosing:

- **The code overrides the policy.** With `fields` in the entry, selecting or
  clearing a column of that model in the admin has no effect on what is
  archived. Change the entry in the code instead, and the deploy applies it to
  every database.
- **The admin is per database.** A column selected there is selected in that
  database only, so a model that is left to the admin needs the same step in
  every database that uses it each time a field is added.
- `'__all__'` archives a field added later without anyone deciding, including a
  sensitive one. For a model that holds such data, declare `fields` as a list
  (a new field fails the checks) or put the field in `exclude`.
- When a saved policy is active but the archive will not run it (e.g. a field
  of the model is not decided), saving it in the admin shows a warning with the
  problems, since otherwise only the log of the task would tell.

## Index of the archive files

The admin lists the archive from an index in the database (`ArchiveFile`):
the rows of each file and the first and last value of the index field. The
archive task registers every file it writes. Files written before the index
existed, or by another process into the same folders, are registered by the
indexing, which reads each one once.

There is no manual step: the first time the archive of a table is listed in
the admin, if the table was never indexed (e.g. right after the upgrade) or
has files indexed by another field (its ordering changed), the admin queues
the indexing task (`parquet_archive.index_files`, which needs a celery worker)
and warns that the listing may be missing files for a few minutes. It is
queued once; a request pending for more than an hour is queued again. The
indexing can also run at any time:

- in the admin, *Parquet archive → Archive policies*, action *Index the
  archive files of the selected tables* (superusers only);
- or the celery task `parquet_archive.index_files`, which also takes
  `model_names` and can be scheduled to pick up files changed in the storage
  by other processes.

The indexing also removes the files that are no longer in the storage. A file
that cannot be read is skipped with an error in the log. Files without the
index field (written before it was saved) are left out of the listing, with a
warning.

A file removed from the storage outside the library is still in the index
until the next indexing: the admin pages that read it show an error message
instead of the rows, and the detail of its rows goes back to the list with
the message.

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
facets and `date_hierarchy`. Filters and search fields that do not exist in
the parquet files are ignored with a warning on the page.

Text in a field that is now a number or a boolean (written before the field
changed type) is converted to it, so filters and ordering compare numbers; the
primary key is the exception, and stays text when some file has it as text. A
value that the model field does not convert (e.g. `abc` in a field that is now
an integer) is shown as it is in the file, or left empty in the list when the
field cannot show it (e.g. text in a `BooleanField`, or in a foreign key). The
detail of the row shows these values as they are in the file, and also the
columns of fields removed from the model, as text.

In tables with an index field, each page reads only the files it needs:

- the filter of the index field becomes a dedicated filter, with the months
  and, for the month shown, the days that the archive files cover (the
  shortcuts of the default date filter count from today, and the archive only
  has old rows). In tables with few rows per day a file covers several days,
  and days without rows may show up;
- without other filters, search or ordering by another column, the count
  comes from the index and each page reads only its files, in any period.
  Without an `ordering` in the `ModelAdmin` or in the model, the archive is
  listed by the index field, newest first;
- with a search, other filters or ordering by another column, the page reads
  the files of the period. When they are more than `PARQUET_ARCHIVE_MAX_FILES`,
  it shows the rows of the most recent ones, with a link to continue before
  them;
- the link of each row carries its date (`?at=...`), and the detail page reads
  only the files whose range has it.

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
```

CI runs the suite on every supported combination of Python and Django, and a
Django deprecation caused by the library code fails the suite.

### Releasing

Bump `version` in `pyproject.toml` and publish a GitHub release with the
`v<version>` tag. The `publish` workflow checks that the tag matches the
version, builds and publishes to PyPI with trusted publishing, with no token
stored in the repository, and attaches the distributions to the release.

## License

[BSD-3-Clause](LICENSE).
