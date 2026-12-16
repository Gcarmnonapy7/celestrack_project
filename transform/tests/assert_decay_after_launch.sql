-- Verifies no cataloged object has a decay date preceding its launch date.
select
    norad_cat_id,
    launch_date,
    decay_date
from {{ ref('dim_objects') }}
where decay_date is not null
  and launch_date is not null
  and decay_date < launch_date
