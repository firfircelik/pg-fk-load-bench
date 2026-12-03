#!/usr/bin/env python3
"""Remainder: concurrent dim writes (fast cleanup) + 18.7 key cells. Appends to runs_article.jsonl."""
import subprocess, re, json, time, os, random, threading

B = "/workspace/linkedin/bench-2026-12-03"
D = "/tmp/b1203"
DATA = f"{D}/data"
OUT = open(f"{B}/logs/runs_article.jsonl", "a")
VERS = {"18.7": 54187, "19.0": 54190}
COLS = ("sale_id bigint, date_key int, store_key int, product_key int, "
        "customer_key bigint, qty int, amount numeric(12,2)")
CSV5 = f"{DATA}/sales.csv"
cur = "19.0"  # already running
t0 = time.time()

def rec(**k):
    k["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    k["elapsed_s"] = round(time.time() - t0, 1)
    line = json.dumps(k)
    print(line, flush=True)
    OUT.write(line + "\n")
    OUT.flush()

def bin(v):
    return f"{B}/pg-{v}/bin"

def pgctl(v, a):
    subprocess.run([f"{bin(v)}/pg_ctl", "-D", f"{D}/data-{v}", "-l", f"{B}/logs/server-{v}.log", "-w", a],
                   check=True, capture_output=True)

def psql(v, sql, check=True, tuples=False):
    cmd = [f"{bin(v)}/psql", "-X", "-v", "ON_ERROR_STOP=1", "-p", str(VERS[v]), "-h", "/tmp", "-d", "bench"]
    if tuples:
        cmd.extend(["-t", "-A"])
    r = subprocess.run(cmd, input=sql, text=True, capture_output=True)
    if check and r.returncode:
        raise SystemExit(f"PSQL {v} failed:\n{r.stderr}\nSQL was:\n{sql[:500]}")
    return r

def timed(v, sql):
    r = psql(v, "\\timing on\n" + sql + "\n\\timing off\n")
    ms = [float(x) for x in re.findall(r"Time: ([\d.]+) ms", r.stdout)]
    return r.stdout, ms

def cleanup_temp_keys(v):
    """Delete experimental dim keys without per-row shadow triggers, then resync shadow."""
    psql(v, """
    DROP TABLE IF EXISTS fact_sales;
    ALTER TABLE dim_customer_p DISABLE TRIGGER trg_ck_ins;
    ALTER TABLE dim_customer_p DISABLE TRIGGER trg_ck_del;
    ALTER TABLE dim_customer_p DISABLE TRIGGER trg_ck_upd;
    DELETE FROM dim_customer_p WHERE customer_key >= 3000001;
    TRUNCATE customer_keys;
    INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;
    ALTER TABLE dim_customer_p ENABLE TRIGGER trg_ck_ins;
    ALTER TABLE dim_customer_p ENABLE TRIGGER trg_ck_del;
    ALTER TABLE dim_customer_p ENABLE TRIGGER trg_ck_upd;
    """)

def drift_state(v):
    return psql(v, """
    SELECT 'DIM='||(SELECT count(*) FROM dim_customer_p)
    || ' SHADOW='||(SELECT count(*) FROM customer_keys)
    || ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM dim_customer_p d WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=d.customer_key))
    || ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM customer_keys k WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=k.customer_key));
    """, tuples=True).stdout.strip()

rec(kind="setup", step="rest_script_start", note="prior 200k trigger-delete was cancelled after 9 min; serial_200k insert already recorded")

def insert_range(lo, hi, out):
    r = psql("19.0", f"INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series({lo}, {hi}) g;", check=False)
    out.append(r)

# two sessions, 100k each, distinct ranges
outs = []
t1 = threading.Thread(target=insert_range, args=(3000001, 3100000, outs))
t2 = threading.Thread(target=insert_range, args=(3100001, 3200000, outs))
w0 = time.perf_counter()
t1.start(); t2.start(); t1.join(); t2.join()
wall = (time.perf_counter() - w0) * 1000
rcs = [r.returncode for r in outs]
errs = [(r.stderr or "")[-200:] for r in outs if r.returncode]
rec(kind="concurrent", step="two_sessions_100k_each", version="19.0", wall_ms=round(wall, 3),
    returncodes=rcs, errs=errs, rows=200000)
rec(kind="concurrent", step="drift_after_two_sessions", version="19.0", state=drift_state("19.0"))

# COPY 20k to fact (FK shadow) while another session inserts 50k new dim keys
psql("19.0", f"""
COPY (SELECT * FROM stage_sales WHERE sale_id BETWEEN 1 AND 20000)
  TO '{DATA}/batch20k.csv' WITH (FORMAT csv);
DROP TABLE IF EXISTS fact_sales;
CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES customer_keys);
CHECKPOINT;
""")
copy_out = {}
def do_copy():
    r = psql("19.0", f"COPY fact_sales FROM '{DATA}/batch20k.csv' WITH (FORMAT csv);")
    copy_out["r"] = r
ins_out = []
tc = threading.Thread(target=do_copy)
ti = threading.Thread(target=insert_range, args=(3300001, 3350000, ins_out))
w0 = time.perf_counter()
tc.start(); ti.start(); tc.join(); ti.join()
wall = (time.perf_counter() - w0) * 1000
state = psql("19.0", """
SELECT 'FACT='||(SELECT count(*) FROM fact_sales)
|| ' FACT_ORPHAN_VS_SHADOW='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=f.customer_key))
|| ' FACT_ORPHAN_VS_DIM='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=f.customer_key))
|| ' DIM='||(SELECT count(*) FROM dim_customer_p)
|| ' SHADOW='||(SELECT count(*) FROM customer_keys)
|| ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM dim_customer_p d WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=d.customer_key))
|| ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM customer_keys k WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=k.customer_key));
""", tuples=True).stdout.strip()
rec(kind="concurrent", step="copy_20k_during_dim_insert_50k", version="19.0", wall_ms=round(wall, 3),
    copy_rc=copy_out["r"].returncode, insert_rc=ins_out[0].returncode if ins_out else None, state=state)

cleanup_temp_keys("19.0")
rec(kind="concurrent", step="drift_after_cleanup", version="19.0", state=drift_state("19.0"),
    note="cleanup disabled triggers, deleted keys >= 3000001, rebuilt shadow")

rec(kind="setup", step="skip_20m", reason="optional 20M skipped: not cheap after a 9-minute trigger-delete; 10k-5M sweep already collected")

# ---------- 18.7 key cells ----------
pgctl("19.0", "stop")
pgctl("18.7", "start")
cur = "18.7"
psql("18.7", """
SELECT pg_prewarm(c) FROM unnest(ARRAY['dim_date','dim_store','dim_product','dim_customer',
 'dim_date_pkey','dim_store_pkey','dim_product_pkey','dim_customer_pkey','stage_sales',
 'dim_customer_p_0','dim_customer_p_1','dim_customer_p_2','dim_customer_p_3',
 'dim_customer_p_4','dim_customer_p_5','dim_customer_p_6','dim_customer_p_7']::text[]) c;
SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE 'dim_customer_p_%';
""")
# shadow on 18.7
exists = psql("18.7", "SELECT to_regclass('customer_keys') IS NOT NULL;", tuples=True).stdout.strip()
if exists == "t":
    n = int(psql("18.7", "SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip())
else:
    n = 0
if n != 2000000:
    psql("18.7", "DROP TABLE IF EXISTS fact_sales; DROP TABLE IF EXISTS customer_keys CASCADE;")
    psql("18.7", "CREATE TABLE customer_keys(customer_key bigint PRIMARY KEY);")
    o, ms = timed("18.7", "INSERT INTO customer_keys SELECT customer_key FROM dim_customer;")
    rec(kind="setup", step="populate_customer_keys", version="18.7", ms=ms[0], rows=2000000)
else:
    rec(kind="setup", step="reuse_customer_keys", version="18.7", rows=n)
psql("18.7", "SELECT pg_prewarm('customer_keys'); SELECT pg_prewarm('customer_keys_pkey');")

def ddl_fk(parent):
    return f"CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES {parent});"
def ddl_4fk(parent):
    return (f"CREATE TABLE fact_sales({COLS}, "
            f"CONSTRAINT fk_date FOREIGN KEY (date_key) REFERENCES dim_date, "
            f"CONSTRAINT fk_store FOREIGN KEY (store_key) REFERENCES dim_store, "
            f"CONSTRAINT fk_prod FOREIGN KEY (product_key) REFERENCES dim_product, "
            f"CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES {parent});")

def copy_ms(v, create_sql, csv):
    psql(v, "DROP TABLE IF EXISTS fact_sales;")
    psql(v, create_sql + " CHECKPOINT;")
    o, ms = timed(v, f"COPY fact_sales FROM '{csv}' WITH (FORMAT csv); SELECT 'ROWS='||count(*) FROM fact_sales;")
    n = int(re.findall(r"ROWS=(\d+)", o)[-1])
    return ms[0], n

cells18 = []
for var, parent, parts, strat, fks in [
    ("B_shadow", "customer_keys", 0, "shadow", 1),
    ("plain_parent", "dim_customer", 0, "plain", 1),
    ("fk4_shadow", "customer_keys", 0, "shadow", 4),
    ("fk4_plain", "dim_customer", 0, "plain", 4),
    ("A_partref8", "dim_customer_p", 8, "hash", 1),
]:
    for r in range(3):
        cells18.append((var, parent, parts, strat, fks, r))
random.seed(18187)
random.shuffle(cells18)
for var, parent, parts, strat, fks, r in cells18:
    ddl = ddl_4fk(parent) if fks == 4 else ddl_fk(parent)
    ms, n = copy_ms("18.7", ddl, CSV5)
    rec(kind="load", variant=var, version="18.7", rows=n, batch=5000000, load="copy",
        parent=parent, parts=parts, strategy=strat, fks=fks, rep=r, ms=ms)

pgctl("18.7", "stop")
OUT.close()
print("ARTICLE_BENCH_DONE", flush=True)
