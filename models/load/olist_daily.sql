{{ config(materialized='table', order_by='(order_date, section)') }}

-- Один заказ может быть оплачен несколькими способами.
with payment_methods as (
    select
        order_id,
        arrayStringConcat(arraySort(groupUniqArray(payment_type)), ' + ') as methods
    from {{ source('s01_extract_data', 'order_payments') }}
    group by order_id
),

orders as (
    select
        o.order_id as order_id,
        toDate(o.order_purchase_timestamp) as order_date,
        o.order_status as order_status,
        nullIf(p.methods, '') as payment_type
    from {{ source('s01_extract_data', 'orders') }} as o
    left join payment_methods as p on o.order_id = p.order_id
)

select
    order_date,
    'orders' as section,
    order_status,
    null as review_score,
    payment_type,
    count() as value
from orders
group by order_date, order_status, payment_type

union all

-- Считаем уникальные отзывы внутри каждого разреза.
select
    o.order_date,
    'reviews' as section,
    o.order_status,
    toUInt8(r.review_score) as review_score,
    o.payment_type,
    uniqExact(r.review_id) as value
from orders as o
inner join {{ source('s01_extract_data', 'order_reviews') }} as r
    on o.order_id = r.order_id
group by o.order_date, o.order_status, r.review_score, o.payment_type
