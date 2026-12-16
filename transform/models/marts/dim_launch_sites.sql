select
    upper(trim(launch_site_code)) as launch_site_code,
    trim(site_name) as site_name,
    trim(country) as country,
    cast(latitude as double) as latitude,
    cast(longitude as double) as longitude
from {{ ref('launch_sites') }}
