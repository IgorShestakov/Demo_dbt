{{config(materialized='table')}}
SELECT DISTINCT 
        order_id, 
        product_id,
FROM  
    {{source('s01_extract_data','order_items')}} as items




SELECT review_id, 
       toInt8(review_score) as review_score,
       review_comment_title,
       review_comment_message
FROM  {{source('s01_extract_data','order_reviews')}}




SELECT DISTINCT order_id, Count(distinct order_id) as total_reviews
FROM  {{source('s01_extract_data','order_items')}}
GROUP BY order_id


SELECT DISTINCT *
FROM  {{source('s01_extract_data','order_items')}}
