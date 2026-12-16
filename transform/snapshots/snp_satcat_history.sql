{% snapshot snp_satcat_history %}

{{
    config(
        schema='snapshots',
        unique_key='norad_cat_id',
        strategy='check',
        check_cols=['ops_status_code', 'decay_date', 'apogee', 'perigee', 'inclination'],
        invalidate_hard_deletes=True
    )
}}

select
    cast(trim(norad_cat_id) as bigint) as norad_cat_id,
    nullif(trim(object_id), '') as object_id,
    nullif(trim(object_name), '') as object_name,
    upper(nullif(trim(object_type), '')) as object_type,
    nullif(trim(ops_status_code), '') as ops_status_code,
    upper(nullif(trim(owner), '')) as owner_code,
    try_cast(nullif(trim(launch_date), '') as date) as launch_date,
    upper(nullif(trim(launch_site), '')) as launch_site_code,
    try_cast(nullif(trim(decay_date), '') as date) as decay_date,
    try_cast(nullif(trim(apogee), '') as double) as apogee,
    try_cast(nullif(trim(perigee), '') as double) as perigee,
    try_cast(nullif(trim(inclination), '') as double) as inclination,
    cast(ingested_at as timestamptz) as ingested_at
from read_parquet(
    's3://{{ env_var("RAW_S3_BUCKET", "orbital-warehouse-raw-landing-local") }}/satcat/**/*.parquet',
    union_by_name=true
)
where try_cast(trim(norad_cat_id) as bigint) is not null
qualify row_number() over (
    partition by cast(trim(norad_cat_id) as bigint)
    order by cast(ingested_at as timestamptz) desc
) = 1

{% endsnapshot %}
