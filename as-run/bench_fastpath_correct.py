#!/usr/bin/env python3
"""Rerun only the two B correctness tests that failed on psql wrapping."""
import subprocess, json, time, os

B = "/workspace/linkedin/bench-2026-12-03"
BIN = f"{B}/pg-19.0/bin"
PORT = 54190
COLS = "sale_id bigint, date_key int, store_key int, product_key int, customer_key bigint, qty int, amount numeric(12,2)"
OUT = open(f"{B}/logs/runs_fastpath.jsonl", "a")

def rec(**k):
    k["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    line = json.dumps(k)
    print(line, flush=True)
    OUT.write(line + "\n")
    OUT.flush()

def psql(sql, check=True, extra=None):
    cmd = [f"{BIN}/psql", "-X", "-t", "-A", "-v", "ON_ERROR_STOP=1", "-p", str(PORT), "-h", "/tmp", "-d", "bench"]
    if extra:
        cmd.extend(extra)
    r = subprocess.run(cmd, input=sql, text=True, capture_output=True)
    if check and r.returncode:
        raise SystemExit(r.stderr)
    return r

def pgctl(a):
    subprocess.run([f"{BIN}/pg_ctl", "-D", "/tmp/b1203/data-19.0", "-l", f"{B}/logs/server-19.0.log", "-w", a],
                   check=True, capture_output=True)

# keys for mid-COPY delete, unaligned
keys = psql("SELECT string_agg(customer_key::text, ',') FROM (SELECT DISTINCT customer_key FROM stage_sales WHERE sale_id BETWEEN 1 AND 20000 LIMIT 200) s;").stdout.strip()
assert keys and "\n" not in keys and keys[0].isdigit(), repr(keys[:80])
print("nkeys", keys.count(",")+1, flush=True)

psql("DROP TABLE IF EXISTS fact_sales;")
psql(f"CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES customer_keys); CHECKPOINT;")

copy_proc = subprocess.Popen(
    [f"{BIN}/psql", "-X", "-t", "-A", "-v", "ON_ERROR_STOP=1", "-p", str(PORT), "-h", "/tmp", "-d", "bench", "-c",
     "COPY fact_sales FROM '/tmp/b1203/data/batch20k.csv' WITH (FORMAT csv);"],
    text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
time.sleep(0.05)
del_r = psql(f"DELETE FROM dim_customer_p WHERE customer_key IN ({keys}) RETURNING customer_key;", check=False)
copy_out, copy_err = copy_proc.communicate()
rec(kind="correctness_concurrent_delete",
    copy_returncode=copy_proc.returncode,
    copy_err=(copy_err or "").strip()[-400:],
    copy_out=(copy_out or "").strip()[-200:],
    delete_returncode=del_r.returncode,
    delete_err=(del_r.stderr or "").strip()[-400:],
    delete_n=len([x for x in (del_r.stdout or "").splitlines() if x.strip().isdigit()]),
    note="rerun: DELETE 200 dim_customer_p keys while COPY 20k valid rows into fact FK'd to customer_keys")

o = psql("""
SELECT 'FACT='||(SELECT count(*) FROM fact_sales)
|| ' SHADOW='||(SELECT count(*) FROM customer_keys)
|| ' DIM_P='||(SELECT count(*) FROM dim_customer_p)
|| ' FACT_ORPHAN_VS_DIM='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=f.customer_key))
|| ' FACT_ORPHAN_VS_SHADOW='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=f.customer_key))
|| ' DIM_MISSING_FROM_SHADOW='||(SELECT count(*) FROM dim_customer_p d WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=d.customer_key))
|| ' SHADOW_MISSING_FROM_DIM='||(SELECT count(*) FROM customer_keys k WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=k.customer_key));
""").stdout.strip()
rec(kind="correctness_concurrent_delete_aftermath", raw=o)

# Restore dim + shadow from plain dim_customer, drop fact
psql("""
DROP TABLE IF EXISTS fact_sales;
INSERT INTO dim_customer_p
SELECT c.* FROM dim_customer c
WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p p WHERE p.customer_key=c.customer_key);
TRUNCATE customer_keys;
INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;
""")

# Delete-after-load: successful B load, then DELETE an in-use key from dim_customer_p
psql(f"CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES customer_keys);")
psql("COPY fact_sales FROM '/tmp/b1203/data/batch20k.csv' WITH (FORMAT csv);")
one_key = psql("SELECT customer_key FROM fact_sales LIMIT 1;").stdout.strip()
assert one_key.isdigit(), repr(one_key)
r = psql(f"DELETE FROM dim_customer_p WHERE customer_key = {one_key};", check=False)
state = psql(f"""
SELECT 'IN_DIM='||EXISTS (SELECT 1 FROM dim_customer_p WHERE customer_key={one_key})
|| ' IN_SHADOW='||EXISTS (SELECT 1 FROM customer_keys WHERE customer_key={one_key})
|| ' IN_FACT='||EXISTS (SELECT 1 FROM fact_sales WHERE customer_key={one_key});
""").stdout.strip()
rec(kind="correctness_delete_after_load",
    key=one_key,
    delete_returncode=r.returncode,
    delete_err=(r.stderr or "").strip()[-400:],
    state=state,
    note="DELETE one in-use key from dim_customer_p after a successful B load")

# Restore and stop
psql("""
DROP TABLE IF EXISTS fact_sales;
INSERT INTO dim_customer_p
SELECT c.* FROM dim_customer c
WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p p WHERE p.customer_key=c.customer_key);
TRUNCATE customer_keys;
INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;
""")
o = psql("SELECT 'DIM_P='||count(*) FROM dim_customer_p; SELECT 'SHADOW='||count(*) FROM customer_keys;").stdout.strip()
rec(kind="restore", raw=o)
pgctl("stop")
OUT.close()
print("CORRECTNESS_DONE", flush=True)
