with satcat as (
    select * from {{ ref('stg_satcat') }}
),

classified as (
    select
        *,
        (decay_date is not null or ops_status_code = 'D') as is_decayed,
        case
            when decay_date is not null or ops_status_code = 'D' then 'Decayed'
            when perigee between 35000 and 36500
             and apogee between 35000 and 36500 then 'GEO'
            when apogee < 2000 then 'LEO'
            when apogee >= 2000 and perigee < 35000 then 'MEO'
            else 'HEO / Deep Space'
        end as orbit_regime,
        case
            when apogee is not null and perigee is not null
            then (apogee + perigee) / 2.0
        end as mean_altitude_km
    from satcat
)

select * from classified
