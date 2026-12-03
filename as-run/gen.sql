SELECT setseed(0.42);
COPY (
 SELECT g AS sale_id,
        20200101 + (random()*3652)::int,
        1 + (random()*999)::int,
        1 + (random()*99999)::int,
        1 + (random()*1999999)::bigint,
        1 + (random()*9)::int,
        round((random()*500)::numeric, 2)
 FROM generate_series(1, 5000000) g
) TO '/tmp/b1203/data/sales.csv' WITH (FORMAT csv);
