
SELECT 'DIM='||(SELECT count(*) FROM dim_customer_p)
|| ' SHADOW='||(SELECT count(*) FROM customer_keys)
|| ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM (SELECT customer_key FROM dim_customer_p EXCEPT SELECT customer_key FROM customer_keys) s)
|| ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM (SELECT customer_key FROM customer_keys EXCEPT SELECT customer_key FROM dim_customer_p) s);

SELECT 'FACT='||(SELECT count(*) FROM fact_sales)
|| ' ORPHAN_VS_SHADOW='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=f.customer_key))
|| ' ORPHAN_VS_DIM='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=f.customer_key));
