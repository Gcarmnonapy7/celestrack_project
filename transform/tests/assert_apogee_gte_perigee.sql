-- Verifies apogee altitude is always greater than or equal to perigee altitude.
select
    norad_cat_id,
    apogee,
    perigee
from {{ ref('dim_objects') }}
where apogee is not null
  and perigee is not null
  and apogee < perigee
