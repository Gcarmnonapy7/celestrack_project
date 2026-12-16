-- Verifies SCD Type 2 snapshot never produces duplicate active rows per NORAD catalog ID.
select
    norad_cat_id,
    count(*) filter (where is_current) as active_row_count
from {{ ref('dim_object_history') }}
group by norad_cat_id
having count(*) filter (where is_current) > 1
