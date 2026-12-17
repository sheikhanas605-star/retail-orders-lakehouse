-- A calendar: one row per day. date_key (YYYYMMDD) is what fact tables join on.
select
    cast(strftime(d, '%Y%m%d') as integer) as date_key,
    cast(d as date) as date_day,
    dayname(d) as day_name,
    isodow(d) as day_of_week,
    isodow(d) in (6, 7) as is_weekend,
    weekofyear(d) as week_of_year,
    month(d) as month,
    monthname(d) as month_name,
    year(d) as year
from generate_series(timestamp '2026-01-01', timestamp '2027-12-31', interval 1 day) as t(d)
