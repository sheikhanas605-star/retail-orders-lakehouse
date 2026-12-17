-- SCD Type 2 customer dimension: one row per version of a customer.
-- customer_key identifies a version, so a fact row links to the customer as they were then.
-- The first version is stretched back to 1900, so orders placed before the first recorded
-- change still find a version.
with versions as (
    select
        *,
        row_number() over (partition by customer_id order by dbt_valid_from) as version
    from {{ ref('customers_snapshot') }}
)

select
    dbt_scd_id as customer_key,
    customer_id,
    name,
    email,
    city,
    tier,
    case when version = 1 then cast('1900-01-01' as timestamp) else dbt_valid_from end as valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to = cast('9999-12-31' as timestamp) as is_current,
    version
from versions
