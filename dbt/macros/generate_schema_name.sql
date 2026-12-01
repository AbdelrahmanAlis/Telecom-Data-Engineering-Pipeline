{#
  Override dbt's default generate_schema_name macro.

  Why this is needed:
  By default, dbt concatenates <target_schema>_<custom_schema> (e.g. public_silver).
  Our warehouse already has explicit schemas (bronze, ops, silver, gold) created
  by docker/postgres/init/01_schemas.sql. Using the custom schema name verbatim
  when provided ensures models land directly in `silver` and `gold`.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set suffix = var('schema_suffix', '') -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}{{ suffix }}
    {%- else -%}
        {{ custom_schema_name | trim }}{{ suffix }}
    {%- endif -%}
{%- endmacro %}
