-- dims (identical in both versions)
DROP TABLE IF EXISTS fact_sales, fact_sales_p, stage_sales, dim_date, dim_store, dim_product, dim_customer, dim_customer_p CASCADE;
CREATE TABLE dim_date(date_key int PRIMARY KEY, d date NOT NULL);
CREATE TABLE dim_store(store_key int PRIMARY KEY, name text NOT NULL);
CREATE TABLE dim_product(product_key int PRIMARY KEY, name text NOT NULL, category text NOT NULL);
CREATE TABLE dim_customer(customer_key bigint PRIMARY KEY, name text NOT NULL, segment text NOT NULL);
-- same customer dim, hash partitioned (8 partitions)
CREATE TABLE dim_customer_p(customer_key bigint PRIMARY KEY, name text NOT NULL, segment text NOT NULL) PARTITION BY HASH (customer_key);
DO $$ BEGIN FOR i IN 0..7 LOOP EXECUTE format('CREATE TABLE dim_customer_p_%s PARTITION OF dim_customer_p FOR VALUES WITH (MODULUS 8, REMAINDER %s)', i, i); END LOOP; END $$;
INSERT INTO dim_date SELECT 20200101 + g, DATE '2020-01-01' + g FROM generate_series(0,3652) g;
INSERT INTO dim_store SELECT g, 'store_'||g FROM generate_series(1,1000) g;
INSERT INTO dim_product SELECT g, 'product_'||g, 'cat_'||(g%50) FROM generate_series(1,100000) g;
INSERT INTO dim_customer SELECT g, 'customer_'||g, 'seg_'||(g%7) FROM generate_series(1,2000000) g;
INSERT INTO dim_customer_p SELECT * FROM dim_customer;
CREATE TABLE stage_sales(sale_id bigint, date_key int, store_key int, product_key int, customer_key bigint, qty int, amount numeric(12,2));
COPY stage_sales FROM '/tmp/b1203/data/sales.csv' WITH (FORMAT csv);
VACUUM ANALYZE;
