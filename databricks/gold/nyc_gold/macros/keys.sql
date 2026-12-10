{# Key helpers. A dimension and the facts that point at it must call the SAME macro, so their keys agree. #}

{# A missing date, or one outside dim_date's range (var date_start .. date_end), becomes -1 (Unknown). #}
{% macro date_key(col) %}coalesce(case when {{ col }} >= to_date('{{ var("date_start") }}') and {{ col }} <= to_date('{{ var("date_end") }}') then cast(date_format({{ col }}, 'yyyyMMdd') as int) end, -1){% endmacro %}

{% macro complaint_key(agency, complaint_type) %}case when {{ agency }} is null and {{ complaint_type }} is null then '-1' else md5(concat_ws('|', coalesce({{ agency }}, '~'), coalesce({{ complaint_type }}, '~'))) end{% endmacro %}

{% macro permit_type_key(job_type, permit_type, permit_subtype, work_type) %}case when {{ job_type }} is null and {{ permit_type }} is null and {{ permit_subtype }} is null and {{ work_type }} is null then '-1' else md5(concat_ws('|', coalesce({{ job_type }}, '~'), coalesce({{ permit_type }}, '~'), coalesce({{ permit_subtype }}, '~'), coalesce({{ work_type }}, '~'))) end{% endmacro %}
