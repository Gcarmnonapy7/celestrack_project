with raw_parquet as (
    select *
    from read_parquet(
        's3://{{ env_var("RAW_S3_BUCKET", "orbital-warehouse-raw-landing-local") }}/ucs/latest/*.parquet',
        union_by_name=true
    )
),

staged as (
    select
        cast(trim(norad_number) as bigint) as norad_cat_id,
        nullif(trim(current_official_name_of_satellite), '') as official_satellite_name,
        nullif(trim(operator_owner), '') as operator_name,
        nullif(trim(country_of_operator_owner), '') as operator_country,
        nullif(trim(users), '') as user_category,
        nullif(trim(purpose), '') as mission_purpose,
        nullif(trim(detailed_purpose), '') as detailed_purpose,
        nullif(trim(class_of_orbit), '') as ucs_orbit_class,
        nullif(trim(type_of_orbit), '') as ucs_orbit_type,
        try_cast(replace(nullif(trim(launch_mass_kgx), ''), ',', '') as double) as launch_mass_kg,
        try_cast(replace(nullif(trim(dry_mass_kgx), ''), ',', '') as double) as dry_mass_kg,
        try_cast(replace(nullif(trim(expected_lifetime_yrsx), ''), ',', '') as double) as expected_lifetime_yrs,
        nullif(trim(contractor), '') as contractor,
        nullif(trim(country_of_contractor), '') as contractor_country,
        nullif(trim(launch_vehicle), '') as launch_vehicle,
        cast(ingested_at as timestamptz) as ingested_at,
        _dlt_id
    from raw_parquet
    where try_cast(trim(norad_number) as bigint) is not null
),

deduplicated as (
    select
        norad_cat_id,
        official_satellite_name,
        operator_name,
        operator_country,
        user_category,
        mission_purpose,
        detailed_purpose,
        ucs_orbit_class,
        ucs_orbit_type,
        launch_mass_kg,
        dry_mass_kg,
        expected_lifetime_yrs,
        contractor,
        contractor_country,
        launch_vehicle,
        ingested_at
    from staged
    qualify row_number() over (
        partition by norad_cat_id
        order by ingested_at desc, official_satellite_name nulls last, _dlt_id
    ) = 1
)

select * from deduplicated
