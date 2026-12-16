with objects as (
    select * from {{ ref('int_orbit_regimes') }}
),

launch_events as (
    select
        cast(norad_cat_id as varchar) || '_LAUNCH' as event_id,
        norad_cat_id,
        object_type,
        owner_code,
        launch_site_code,
        orbit_regime,
        'LAUNCH' as event_type,
        launch_date as event_date,
        cast(extract(year from launch_date) as integer) as event_year,
        1 as event_delta
    from objects
    where launch_date is not null
),

decay_events as (
    select
        cast(norad_cat_id as varchar) || '_DECAY' as event_id,
        norad_cat_id,
        object_type,
        owner_code,
        launch_site_code,
        orbit_regime,
        'DECAY' as event_type,
        decay_date as event_date,
        cast(extract(year from decay_date) as integer) as event_year,
        -1 as event_delta
    from objects
    where decay_date is not null
)

select * from launch_events
union all
select * from decay_events
