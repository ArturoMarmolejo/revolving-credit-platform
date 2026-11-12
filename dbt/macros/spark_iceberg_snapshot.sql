{# Override of dbt-spark's snapshot staging macros so snapshots work when the default
   Spark catalog is an Iceberg catalog (which cannot store views). The comparison view
   is a session-scoped TEMPORARY view instead. #}

{% macro spark_build_snapshot_staging_table(strategy, sql, target_relation) %}
    {% set tmp_identifier = target_relation.identifier ~ '__dbt_tmp' %}
    {%- set tmp_relation = api.Relation.create(identifier=tmp_identifier,
                                                schema=none,
                                                database=none,
                                                type='view') -%}

    {% set select = snapshot_staging_table(strategy, sql, target_relation) %}

    {% call statement('build_snapshot_staging_relation') %}
        create or replace temporary view {{ tmp_identifier }} as {{ select }}
    {% endcall %}

    {% do return(tmp_relation) %}
{% endmacro %}


{% macro spark__post_snapshot(staging_relation) %}
    {# nothing to drop: a temporary view vanishes with the Spark session #}
{% endmacro %}
