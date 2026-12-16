with objects as (
    select * from {{ ref('int_orbit_regimes') }}
),

ucs as (
    select * from {{ ref('stg_ucs') }}
),

sites as (
    select * from {{ ref('dim_launch_sites') }}
)

select
    o.norad_cat_id,
    o.object_id,
    o.object_name,
    o.object_type,
    o.ops_status_code,
    o.is_decayed,
    o.owner_code,
    o.launch_date,
    cast(extract(year from o.launch_date) as integer) as launch_year,
    o.decay_date,
    cast(extract(year from o.decay_date) as integer) as decay_year,
    o.launch_site_code,
    s.site_name as launch_site_name,
    s.country as launch_site_country,
    o.apogee,
    o.perigee,
    o.mean_altitude_km,
    o.inclination,
    o.period,
    o.rcs,
    o.data_status_code,
    o.orbit_center,
    o.orbit_type,
    o.orbit_regime,
    u.official_satellite_name,
    u.operator_name,
    u.operator_country,
    u.user_category,
    u.mission_purpose,
    u.detailed_purpose,
    u.ucs_orbit_class,
    u.ucs_orbit_type,
    u.launch_mass_kg,
    u.dry_mass_kg,
    u.expected_lifetime_yrs,
    u.contractor,
    u.contractor_country,
    u.launch_vehicle,
    o.ingested_at
from objects as o
left join ucs as u
    on o.norad_cat_id = u.norad_cat_id
left join sites as s
    on o.launch_site_code = s.launch_site_code
