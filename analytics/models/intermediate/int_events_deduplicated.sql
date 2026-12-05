{{
    config(
        materialized='incremental',
        unique_key='event_id'
    )
}}

{% set lookback_days = var('gh_archive_lookback_days', 3) %}
{% if lookback_days is not integer or lookback_days < 0 %}
    {{ exceptions.raise_compiler_error('gh_archive_lookback_days must be a non-negative integer') }}
{% endif %}

{% set partition_start = none %}
{% if is_incremental() and execute %}
    {% set reprocess_from = var('gh_archive_reprocess_from', none) %}
    {% if reprocess_from is not none %}
        {% set escaped_date = (reprocess_from | string).replace("'", "''") %}
        {% set start_query %}
            SELECT CAST('{{ escaped_date }}' AS DATE)
        {% endset %}
    {% else %}
        {% set start_query %}
            SELECT CAST(MAX(partition_date) - INTERVAL '{{ lookback_days }} days' AS DATE)
            FROM {{ this }}
        {% endset %}
    {% endif %}
    {% set partition_start = run_query(start_query).columns[0].values()[0] %}
{% endif %}

SELECT
    event_id,
    event_type,
    event_at,
    event_date,
    actor_id,
    repo_id,
    org_id,
    is_public,
    repo_name,
    actor_login,
    org_login,
    partition_date,
    _ingested_at
FROM {{ ref('stg_events') }}

{% if partition_start is not none %}
WHERE partition_date >= CAST('{{ partition_start }}' AS DATE)
{% endif %}
QUALIFY ROW_NUMBER() OVER(
    PARTITION BY event_id
    ORDER BY _ingested_at DESC
) = 1
