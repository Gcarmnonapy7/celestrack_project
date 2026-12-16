with snapshot_rows as (
    select * from {{ ref('snp_satcat_history') }}
)

select
    dbt_scd_id as history_sk,
    norad_cat_id,
    object_id,
    object_name,
    object_type,
    owner_code,
    ops_status_code,
    launch_date,
    launch_site_code,
    decay_date,
    apogee,
    perigee,
    inclination,
    case
        when decay_date is not null or ops_status_code = 'D' then 'Decayed'
        when perigee between 35000 and 36500
         and apogee between 35000 and 36500 then 'GEO'
        when apogee < 2000 then 'LEO'
        when apogee >= 2000 and perigee < 35000 then 'MEO'
        else 'HEO / Deep Space'
    end as orbit_regime,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current,
    lag(ops_status_code) over (
        partition by norad_cat_id
        order by dbt_valid_from
    ) as previous_ops_status_code,
    lag(decay_date) over (
        partition by norad_cat_id
        order by dbt_valid_from
    ) as previous_decay_date
from snapshot_rows
