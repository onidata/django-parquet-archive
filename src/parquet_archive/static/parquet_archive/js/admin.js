'use strict';
{
    // The field choices depend on the model, which the admin takes from ?content_type=<id> as the initial value
    window.addEventListener('load', function() {
        const contentType = document.getElementById('id_content_type');
        if (!contentType) {
            return;
        }

        django.jQuery(contentType).select2().on('change', function() {
            const params = new URLSearchParams(window.location.search);
            params.set('content_type', contentType.value);
            window.location.search = params.toString();
        });
    });
}
