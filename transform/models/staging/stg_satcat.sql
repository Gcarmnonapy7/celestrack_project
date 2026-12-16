with source as (
    select * from {{ source('raw_space', 'raw_satcat') }}
),

staged as (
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
        try_cast(nullif(trim(period), '') as double) as period,
        try_cast(nullif(trim(inclination), '') as double) as inclination,
        try_cast(nullif(trim(apogee), '') as double) as apogee,
        try_cast(nullif(trim(perigee), '') as double) as perigee,
        try_cast(nullif(trim(rcs), '') as double) as rcs,
        nullif(trim(data_status_code), '') as data_status_code,
        upper(nullif(trim(orbit_center), '')) as orbit_center,
        upper(nullif(trim(orbit_type), '')) as orbit_type,
        cast(ingested_at as timestamptz) as ingested_at
    from source
)

select * from staged
