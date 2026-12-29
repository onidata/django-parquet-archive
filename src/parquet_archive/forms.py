import json
from copy import deepcopy

from django import forms
from django.conf import settings
from django.contrib.admin.widgets import FilteredSelectMultiple, get_select2_language
from django.contrib.contenttypes.models import ContentType
from django.utils.translation import gettext, gettext_lazy as _

from parquet_archive.conf import get_column_spec
from parquet_archive.models import ArchivePolicy, spec_columns
from parquet_archive.schema import (
    compact_type, date_field_paths, field_of_path, polars_type_for_field, relations_blocking_delete
)

CONFIGURATION_FIELDS = ('date_fields', 'keep_for', 'unit', 'rows_per_file', 'ordering', 'columns')


class SearchableSelect(forms.Select):
    """Select with the search of autocomplete_fields, over the options on the page."""

    def build_attrs(self, base_attrs, extra_attrs=None):
        attrs = super().build_attrs(base_attrs, extra_attrs)
        return {**attrs, 'data-theme': 'admin-autocomplete', 'lang': get_select2_language()}

    @property
    def media(self):
        extra = '' if settings.DEBUG else '.min'
        language = get_select2_language()
        return forms.Media(
            js=(
                f'admin/js/vendor/jquery/jquery{extra}.js',
                f'admin/js/vendor/select2/select2.full{extra}.js',
                *([f'admin/js/vendor/select2/i18n/{language}.js'] if language else []),
                'admin/js/jquery.init.js',
            ),
            css={'screen': (f'admin/css/vendor/select2/select2{extra}.css', 'admin/css/autocomplete.css')},
        )


class ArchivePolicyForm(forms.ModelForm):
    """Builds the config of the policy, with the choices of the model (admin.js reloads the form when it changes)."""

    content_type = forms.ModelChoiceField(
        queryset=ContentType.objects.order_by('app_label', 'model'),
        widget=SearchableSelect,
        label=_('Model'),
        help_text=_('The selected rows are written to the archive and DELETED from this table.')
    )
    date_fields = forms.MultipleChoiceField(
        label=_('Date fields'),
        widget=FilteredSelectMultiple(_('date fields'), is_stacked=False),
        help_text=_('A row is archived when any of these fields is older than the configured age.')
    )
    keep_for = forms.IntegerField(
        min_value=1,
        label=_('Keep for'),
        help_text=_('Rows older than this are moved to the archive.')
    )
    unit = forms.ChoiceField(
        label=_('Unit'),
        choices=ArchivePolicy.TimeUnit.choices,
        initial=ArchivePolicy.TimeUnit.MONTHS
    )
    rows_per_file = forms.IntegerField(
        min_value=1,
        initial=3000,
        label=_('Rows per file'),
        help_text=_('Number of rows per parquet file. Ideally each file ends up close to 512MB.')
    )
    ordering = forms.ChoiceField(
        required=False,
        label=_('Ordering'),
        help_text=_(
            'Order of the rows in the parquet files, and the field is always saved. With a date field of the model '
            'that is not null (e.g. the creation date), the admin reads only the files of each page.'
        )
    )
    columns = forms.MultipleChoiceField(
        label=_('Saved columns'),
        widget=FilteredSelectMultiple(_('columns'), is_stacked=False),
        help_text=_('The primary key is always saved.')
    )

    class Meta:
        model = ArchivePolicy
        fields = ('content_type', 'active')

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        model = self._get_selected_model()
        self.saved_config = deepcopy(self.instance.config) if self.instance.pk else None

        if self.instance.pk:
            config = self.instance.config
            pk = model._meta.pk.attname if model else None
            self.initial.update({
                'date_fields': config['filter']['fields'],
                'keep_for': config['filter']['keep_for'],
                'unit': config['filter']['unit'],
                'rows_per_file': config['rows_per_file'],
                'ordering': ','.join(config['ordering']),
                'columns': [field for field in self.instance.get_schema_fields() if field != pk],
            })

        if model:
            self._build_choices(model)
        elif self.instance.pk:
            # The model was removed from the project, and the history would record these fields as changed
            for field_name in CONFIGURATION_FIELDS:
                del self.fields[field_name]
        else:
            for field_name in ('date_fields', 'ordering', 'columns'):
                self.fields[field_name].help_text = _('Choose the model to list its fields.')

    def _get_selected_model(self):
        if self.instance.pk:
            return self.instance.content_type.model_class()

        content_type = (
            self.data.get(self.add_prefix('content_type')) if self.is_bound else self.initial.get('content_type')
        )
        if isinstance(content_type, ContentType):
            return content_type.model_class()
        try:
            return ContentType.objects.get(pk=content_type).model_class() if content_type else None
        except (ContentType.DoesNotExist, ValueError, TypeError):
            return None

    def _build_choices(self, model):
        column_choices, unsupported = [], []
        for field in model._meta.concrete_fields:
            if field.primary_key:
                continue
            type_name = polars_type_for_field(field)
            if type_name:
                column_choices.append((field.attname, f'{field.attname} ({type_name})'))
            else:
                unsupported.append(field.attname)

        self.fields['columns'].choices = column_choices
        if unsupported:
            unsupported_text = gettext(
                'Not supported in the archive (encrypted fields, custom value objects...): %(fields)s.'
            ) % {'fields': ', '.join(unsupported)}
            self.fields['columns'].help_text = f"{self.fields['columns'].help_text} {unsupported_text}"
        if not self.instance.pk:
            self.initial.setdefault('columns', [value for value, _ in column_choices])
        spec = get_column_spec(ContentType.objects.get_for_model(model, for_concrete_model=False))
        if 'fields' in spec:
            self._lock_columns(spec_columns(model, spec))

        # NOTE: A saved path outside the choices (e.g. more than one relation deep) stays available
        date_choices = {path: f'{path} ({description})' for path, description in date_field_paths(model)}
        for path in self.initial.get('date_fields') or []:
            date_choices.setdefault(path, path)
        self.fields['date_fields'].choices = list(date_choices.items())

        # NOTE: So does a saved unit (e.g. weeks), otherwise the browser sends the first one
        unit_choices = dict(ArchivePolicy.TimeUnit.choices)
        saved_unit = self.initial.get('unit')
        if saved_unit:
            unit_choices.setdefault(saved_unit, saved_unit)
        self.fields['unit'].choices = list(unit_choices.items())

        ordering_choices = {'': '---------'}
        for field in model._meta.concrete_fields:
            ordering_choices[field.attname] = gettext('%(field)s (ascending)') % {'field': field.attname}
            ordering_choices[f'-{field.attname}'] = gettext('%(field)s (descending)') % {'field': field.attname}
        saved_ordering = self.initial.get('ordering')
        if saved_ordering:
            ordering_choices.setdefault(saved_ordering, saved_ordering)
        self.fields['ordering'].choices = list(ordering_choices.items())

    def _lock_columns(self, columns):
        """Shows the columns of the column spec, which the ones selected here would not change."""
        field = self.fields['columns']
        choices = [(value, label) for value, label in field.choices if value in columns]
        # NOTE: FilteredSelectMultiple ignores disabled in the list of the chosen ones, and browsers show size 1 as a
        # dropdown
        field.widget = forms.SelectMultiple(attrs={'size': max(len(choices), 2)})
        field.choices = choices
        field.disabled, field.required = True, False
        locked_text = gettext('Declared in PARQUET_ARCHIVE_COLUMNS, in the project settings, and not changed here.')
        field.help_text = f'{locked_text} {field.help_text}'
        self.initial['columns'] = [value for value, _ in choices]

    def clean(self):
        cleaned_data = super().clean()

        # Readonly in the admin when editing, so it is not in the form
        content_type = cleaned_data.get('content_type') or getattr(self.instance, 'content_type', None)
        if content_type is None:
            return cleaned_data

        content_type_error_field = 'content_type' if 'content_type' in self.fields else None
        model = content_type.model_class()
        if model is None:
            if not self.instance.pk:
                self.add_error(content_type_error_field, gettext('Model not found in the project.'))
            return cleaned_data

        relations = relations_blocking_delete(model)
        if relations:
            self.add_error(
                content_type_error_field,
                gettext('Rows are deleted after archiving and %(model)s has relations that prevent it: %(relations)s.')
                % {'model': model._meta.label, 'relations': ', '.join(relations)}
            )

        # NOTE: The choices have the saved paths, even the ones whose field left the model
        orderings = [
            item.removeprefix('-') for item in (cleaned_data.get('ordering') or '').split(',') if item not in ('', '?')
        ]
        for field_name, paths in (('date_fields', cleaned_data.get('date_fields', [])), ('ordering', orderings)):
            for path in paths:
                if field_of_path(model, path) is None:
                    self.add_error(field_name, gettext('%(path)s is no longer in the model.') % {'path': path})

        ordering_field = orderings[0] if orderings else ''
        cleaned_data['schema'] = self._build_schema(model, [ordering_field, *cleaned_data.get('columns', [])])
        return cleaned_data

    def _build_schema(self, model, columns):
        pk = model._meta.pk
        if polars_type_for_field(pk) is None:
            self.add_error(
                'columns',
                gettext('The primary key (%(field)s) has no type supported by the archive.') % {'field': pk.attname}
            )

        selected = {pk.attname, *columns}
        types = {field.attname: polars_type_for_field(field) for field in model._meta.concrete_fields}
        return {column: type_name for column, type_name in types.items() if column in selected and type_name}

    def save(self, commit=True):
        # The model was removed from the project
        if 'schema' not in self.cleaned_data:
            return super().save(commit=commit)

        self.instance.config = {
            'rows_per_file': self.cleaned_data['rows_per_file'],
            'filter': {
                'fields': self.cleaned_data['date_fields'],
                'keep_for': self.cleaned_data['keep_for'],
                'unit': self.cleaned_data['unit'],
            },
            'ordering': [item for item in self.cleaned_data['ordering'].split(',') if item],
            'schema': self.cleaned_data['schema'],
        }
        return super().save(commit=commit)

    def config_changes(self):
        """What saving changed in the config, e.g. ['schema.amount: Decimal(14,2) -> Decimal(18,4)']."""
        before, after = _flat_config(self.saved_config or {}), _flat_config(self.instance.config)
        changes = []
        for key in dict.fromkeys([*after, *before]):
            if key not in before:
                changes.append(f'{key} added: {_config_text(after[key])}')
            elif key not in after:
                changes.append(f'{key} removed: {_config_text(before[key])}')
            elif not _same_config_value(key, before[key], after[key]):
                changes.append(f'{key}: {_config_text(before[key])} -> {_config_text(after[key])}')
        return changes


def _flat_config(config):
    """Config with its dicts flattened, e.g. {'filter.keep_for': 3, 'schema.id': 'Int64'}."""
    flat = {}
    for key, value in config.items():
        if isinstance(value, dict):
            flat.update({f'{key}.{inner_key}': inner_value for inner_key, inner_value in value.items()})
        else:
            flat[key] = value
    return flat


def _same_config_value(key, before, after):
    if key.startswith('schema.'):
        return compact_type(before) == compact_type(after)
    return before == after


def _config_text(value):
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
