{{config(materialized='table')}}

SELECT 
o.*, 
{{translate_status('o.order_status')}} as order_status_translated, p.payment_type
FROM {{source('s01_extract_data', 'orders')}} as o
LEFT JOIN {{source('s01_extract_data', 'order_payments')}} p
    on o.order_id = p.order_id



SELECT {{translate_category('product_category_name')}} as name_category_rus
FROM 
{{source('s01_extract_data', 'product_category_name_translation')}}


SELECT *
FROM 
{{source('s01_extract_data', 'product_category_name_translation')}}