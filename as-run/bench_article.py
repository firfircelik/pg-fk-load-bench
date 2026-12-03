#!/usr/bin/env python3
"""Prioritized sweep for the DEV.to article. n=3 unless noted. One run."""
import subprocess, re, json, time, os, sys, random, threading

B = "/workspace/linkedin/bench-2026-12-03"
D = "/tmp/b1203"
DATA = f"{D}/data"
OUT_PATH = f"{B}/logs/runs_article.jsonl"
OUT = open(OUT_PATH, "w")
VERS = {"18.7": 54187, "19.0": 54190}
COLS = ("sale_id bigint, date_key int, store_key int, product_key int, "
        "customer_key bigint, qty int, amount numeric(12,2)")
CSV5 = f"{DATA}/sales.csv"
cur = None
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

def use(v, extra_prewarm=()):
    global cur
    if cur == v:
        return
    if cur:
        pgctl(cur, "stop")
    pgctl(v, "start")
    cur = v
    rels = [
        "dim_date", "dim_store", "dim_product", "dim_customer",
        "dim_date_pkey", "dim_store_pkey", "dim_product_pkey", "dim_customer_pkey", "stage_sales",
    ]
    # existing 8-part hash parent + indexes
    rels += [f"dim_customer_p_{i}" for i in range(8)]
    sql = "SELECT pg_prewarm(c) FROM unnest(ARRAY[" + ",".join(f"'{r}'" for r in rels) + "]::text[]) c;"
    sql += "SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE 'dim_customer_p_%';"
    if extra_prewarm:
        sql += "SELECT pg_prewarm(c) FROM unnest(ARRAY[" + ",".join(f"'{r}'" for r in extra_prewarm) + "]::text[]) c;"
    psql(v, sql)

def copy_ms(v, create_sql, csv, pre_sql=""):
    psql(v, "DROP TABLE IF EXISTS fact_sales;")
    if pre_sql:
        psql(v, pre_sql)
    psql(v, create_sql + " CHECKPOINT;")
    o, ms = timed(v, f"COPY fact_sales FROM '{csv}' WITH (FORMAT csv); SELECT 'ROWS='||count(*) FROM fact_sales;")
    n = int(re.findall(r"ROWS=(\d+)", o)[-1])
    return ms[0], n

def ddl_fk(parent, name="fk_cust"):
    return f"CREATE TABLE fact_sales({COLS}, CONSTRAINT {name} FOREIGN KEY (customer_key) REFERENCES {parent});"

def ddl_4fk(cust_parent):
    return (f"CREATE TABLE fact_sales({COLS}, "
            f"CONSTRAINT fk_date FOREIGN KEY (date_key) REFERENCES dim_date, "
            f"CONSTRAINT fk_store FOREIGN KEY (store_key) REFERENCES dim_store, "
            f"CONSTRAINT fk_prod FOREIGN KEY (product_key) REFERENCES dim_product, "
            f"CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES {cust_parent});")

def make_hash_parent(v, name, npart):
    """Create a hash-partitioned customer-key table populated from dim_customer."""
    psql(v, f"DROP TABLE IF EXISTS {name} CASCADE;")
    psql(v, f"CREATE TABLE {name}(customer_key bigint PRIMARY KEY, name text NOT NULL, segment text NOT NULL) PARTITION BY HASH (customer_key);")
    for i in range(npart):
        psql(v, f"CREATE TABLE {name}_{i} PARTITION OF {name} FOR VALUES WITH (MODULUS {npart}, REMAINDER {i});")
    o, ms = timed(v, f"INSERT INTO {name} SELECT * FROM dim_customer; ANALYZE {name};")
    rec(kind="setup", step=f"populate_{name}", version=v, partitions=npart, strategy="hash", ms=ms[0], rows=2000000)
    # prewarm parts + indexes
    parts = [f"{name}_{i}" for i in range(npart)]
    psql(v, "SELECT pg_prewarm(c) FROM unnest(ARRAY[" + ",".join(f"'{p}'" for p in parts) + "]::text[]) c;"
            f"SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE '{name}_%';")

def make_range_parent(v, name, npart=8, lo=1, hi=2000001):
    psql(v, f"DROP TABLE IF EXISTS {name} CASCADE;")
    psql(v, f"CREATE TABLE {name}(customer_key bigint PRIMARY KEY, name text NOT NULL, segment text NOT NULL) PARTITION BY RANGE (customer_key);")
    width = (hi - lo) // npart
    for i in range(npart):
        a = lo + i * width
        b = lo + (i + 1) * width if i < npart - 1 else hi
        psql(v, f"CREATE TABLE {name}_{i} PARTITION OF {name} FOR VALUES FROM ({a}) TO ({b});")
    o, ms = timed(v, f"INSERT INTO {name} SELECT * FROM dim_customer; ANALYZE {name};")
    rec(kind="setup", step=f"populate_{name}", version=v, partitions=npart, strategy="range", ms=ms[0], rows=2000000)
    psql(v, "SELECT pg_prewarm(c) FROM unnest(ARRAY[" + ",".join(f"'{name}_{i}'" for i in range(npart)) + "]::text[]) c;"
            f"SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE '{name}_%';")

def ensure_shadow(v, table="customer_keys", src="dim_customer"):
    exists = psql(v, f"SELECT to_regclass('{table}') IS NOT NULL;", tuples=True).stdout.strip()
    if exists == "t":
        n = int(psql(v, f"SELECT count(*) FROM {table};", tuples=True).stdout.strip())
        if n == 2000000 and src == "dim_customer":
            rec(kind="setup", step=f"reuse_{table}", version=v, rows=n)
            psql(v, f"SELECT pg_prewarm('{table}'); SELECT pg_prewarm('{table}_pkey');")
            return
        psql(v, f"DROP TABLE IF EXISTS {table} CASCADE;")
    psql(v, f"CREATE TABLE {table}(customer_key bigint PRIMARY KEY);")
    o, ms = timed(v, f"INSERT INTO {table} SELECT customer_key FROM {src};")
    n = int(psql(v, f"SELECT count(*) FROM {table};", tuples=True).stdout.strip())
    rec(kind="setup", step=f"populate_{table}", version=v, ms=ms[0], rows=n, src=src)
    psql(v, f"SELECT pg_prewarm('{table}'); SELECT pg_prewarm('{table}_pkey');")

# ---------- prepare CSVs (once, on the box filesystem) ----------
os.makedirs(DATA, exist_ok=True)
for n, name in [(10000, "sales_10k.csv"), (100000, "sales_100k.csv"), (1000000, "sales_1m.csv")]:
    path = f"{DATA}/{name}"
    if not os.path.exists(path) or os.path.getsize(path) < 1000:
        subprocess.run(f"head -n {n} {CSV5} > {path}", shell=True, check=True)
    rec(kind="setup", step="csv", file=name, rows=n, bytes=os.path.getsize(path))

# ---------- 19.0 first ----------
use("19.0")
ensure_shadow("19.0", "customer_keys", "dim_customer")

# Batch-size sweep: A (8-hash existing dim_customer_p) vs B (shadow). Reuse 5M from earlier run.
batch_cells = []
for rows, csv in [(10000, f"{DATA}/sales_10k.csv"), (100000, f"{DATA}/sales_100k.csv"),
                  (1000000, f"{DATA}/sales_1m.csv")]:
    for var, parent in [("A_partref8", "dim_customer_p"), ("B_shadow", "customer_keys")]:
        for r in range(3):
            batch_cells.append((rows, csv, var, parent, r))
random.seed(20261204)
random.shuffle(batch_cells)
for rows, csv, var, parent, r in batch_cells:
    ms, n = copy_ms("19.0", ddl_fk(parent), csv)
    rec(kind="load", variant=var, version="19.0", rows=n, batch=rows, load="copy",
        parent=parent, parts=8 if var.startswith("A") else 0, strategy="hash" if var.startswith("A") else "shadow",
        rep=r, ms=ms)

# Same-run 5M plain parent (for fair compare to shadow 13.6s / partref 73.8s)
for r in range(3):
    ms, n = copy_ms("19.0", ddl_fk("dim_customer"), CSV5)
    rec(kind="load", variant="plain_parent", version="19.0", rows=n, batch=5000000, load="copy",
        parent="dim_customer", parts=0, strategy="plain", rep=r, ms=ms)

# Partition-count + range (5M, 19.0)
make_hash_parent("19.0", "dim_h1", 1)
make_hash_parent("19.0", "dim_h64", 64)
make_hash_parent("19.0", "dim_h256", 256)
make_range_parent("19.0", "dim_r8", 8)

part_cells = []
for var, parent, parts, strat in [
    ("part_hash_1", "dim_h1", 1, "hash"),
    ("part_hash_64", "dim_h64", 64, "hash"),
    ("part_hash_256", "dim_h256", 256, "hash"),
    ("part_range_8", "dim_r8", 8, "range"),
]:
    for r in range(3):
        part_cells.append((var, parent, parts, strat, r))
random.shuffle(part_cells)
for var, parent, parts, strat, r in part_cells:
    ms, n = copy_ms("19.0", ddl_fk(parent), CSV5)
    rec(kind="load", variant=var, version="19.0", rows=n, batch=5000000, load="copy",
        parent=parent, parts=parts, strategy=strat, rep=r, ms=ms)

# Dim size 200k: 5M fact with keys in 1..200000, 8-hash vs shadow
psql("19.0", """
DROP TABLE IF EXISTS dim_c200k_p CASCADE;
DROP TABLE IF EXISTS dim_c200k CASCADE;
DROP TABLE IF EXISTS customer_keys_200k CASCADE;
CREATE TABLE dim_c200k(customer_key bigint PRIMARY KEY, name text NOT NULL, segment text NOT NULL);
INSERT INTO dim_c200k SELECT * FROM dim_customer WHERE customer_key <= 200000;
CREATE TABLE dim_c200k_p(customer_key bigint PRIMARY KEY, name text NOT NULL, segment text NOT NULL) PARTITION BY HASH (customer_key);
""")
for i in range(8):
    psql("19.0", f"CREATE TABLE dim_c200k_p_{i} PARTITION OF dim_c200k_p FOR VALUES WITH (MODULUS 8, REMAINDER {i});")
psql("19.0", "INSERT INTO dim_c200k_p SELECT * FROM dim_c200k; ANALYZE dim_c200k_p; ANALYZE dim_c200k;")
ensure_shadow("19.0", "customer_keys_200k", "dim_c200k")
csv200 = f"{DATA}/sales_5m_k200k.csv"
if not os.path.exists(csv200) or os.path.getsize(csv200) < 1000:
    # generate from 19.0, fixed seed
    psql("19.0", f"""
    SELECT setseed(0.43);
    COPY (
      SELECT g AS sale_id,
             20200101 + (random()*3652)::int,
             1 + (random()*999)::int,
             1 + (random()*99999)::int,
             1 + (random()*199999)::bigint,
             1 + (random()*9)::int,
             round((random()*500)::numeric, 2)
      FROM generate_series(1, 5000000) g
    ) TO '{csv200}' WITH (FORMAT csv);
    """)
rec(kind="setup", step="csv_200k_keys", file=csv200, bytes=os.path.getsize(csv200))
psql("19.0", "SELECT pg_prewarm(c) FROM unnest(ARRAY['dim_c200k','dim_c200k_pkey',"
     "'dim_c200k_p_0','dim_c200k_p_1','dim_c200k_p_2','dim_c200k_p_3',"
     "'dim_c200k_p_4','dim_c200k_p_5','dim_c200k_p_6','dim_c200k_p_7']::text[]) c;"
     "SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE 'dim_c200k_p_%';")

dim_cells = []
for var, parent, parts, strat in [
    ("dim200k_partref8", "dim_c200k_p", 8, "hash"),
    ("dim200k_shadow", "customer_keys_200k", 0, "shadow"),
    ("dim200k_plain", "dim_c200k", 0, "plain"),
]:
    for r in range(3):
        dim_cells.append((var, parent, parts, strat, r))
random.shuffle(dim_cells)
for var, parent, parts, strat, r in dim_cells:
    ms, n = copy_ms("19.0", ddl_fk(parent), csv200)
    rec(kind="load", variant=var, version="19.0", rows=n, batch=5000000, load="copy",
        parent=parent, parts=parts, strategy=strat, dim_keys=200000, rep=r, ms=ms)

# 4-FK star: customer parent is partitioned vs shadow (date/store/product always plain)
fk4_cells = []
for var, parent, parts, strat in [
    ("fk4_partref8", "dim_customer_p", 8, "hash"),
    ("fk4_shadow", "customer_keys", 0, "shadow"),
    ("fk4_plain", "dim_customer", 0, "plain"),
]:
    for r in range(3):
        fk4_cells.append((var, parent, parts, strat, r))
random.shuffle(fk4_cells)
for var, parent, parts, strat, r in fk4_cells:
    ms, n = copy_ms("19.0", ddl_4fk(parent), CSV5)
    rec(kind="load", variant=var, version="19.0", rows=n, batch=5000000, load="copy",
        parent=parent, parts=parts, strategy=strat, fks=4, rep=r, ms=ms)

# Concurrent dim writes + drift (19.0, triggers on dim_customer_p)
# Recreate triggers in case they were dropped; they should still exist.
psql("19.0", r"""
CREATE OR REPLACE FUNCTION customer_keys_ins() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO customer_keys VALUES (NEW.customer_key); RETURN NEW; END; $$;
CREATE OR REPLACE FUNCTION customer_keys_del() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN DELETE FROM customer_keys WHERE customer_key = OLD.customer_key; RETURN OLD; END; $$;
DROP TRIGGER IF EXISTS trg_ck_ins ON dim_customer_p;
DROP TRIGGER IF EXISTS trg_ck_del ON dim_customer_p;
CREATE TRIGGER trg_ck_ins AFTER INSERT ON dim_customer_p FOR EACH ROW EXECUTE FUNCTION customer_keys_ins();
CREATE TRIGGER trg_ck_del AFTER DELETE ON dim_customer_p FOR EACH ROW EXECUTE FUNCTION customer_keys_del();
""")

def insert_range(lo, hi, out):
    r = psql("19.0", f"INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series({lo}, {hi}) g;", check=False)
    out.append(r)

# serial 200k with trigger (baseline)
o, ms = timed("19.0", "INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series(4000001, 4200000) g;")
rec(kind="concurrent", step="serial_200k_with_trigger", version="19.0", ms=ms[0], rows=200000)
psql("19.0", "DELETE FROM dim_customer_p WHERE customer_key BETWEEN 4000001 AND 4200000;")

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

drift = psql("19.0", """
SELECT 'DIM='||(SELECT count(*) FROM dim_customer_p)
|| ' SHADOW='||(SELECT count(*) FROM customer_keys)
|| ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM dim_customer_p d WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=d.customer_key))
|| ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM customer_keys k WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=k.customer_key));
""", tuples=True).stdout.strip()
rec(kind="concurrent", step="drift_after_two_sessions", version="19.0", state=drift)

# COPY 20k to fact (FK shadow) while a third session inserts 50k new dim keys
psql("19.0", f"""
COPY (SELECT * FROM stage_sales WHERE sale_id BETWEEN 1 AND 20000)
  TO '{DATA}/batch20k.csv' WITH (FORMAT csv);
DROP TABLE IF EXISTS fact_sales;
{ddl_fk('customer_keys')}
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
drift2 = psql("19.0", """
SELECT 'FACT='||(SELECT count(*) FROM fact_sales)
|| ' FACT_ORPHAN_VS_SHADOW='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=f.customer_key))
|| ' FACT_ORPHAN_VS_DIM='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=f.customer_key))
|| ' DIM='||(SELECT count(*) FROM dim_customer_p)
|| ' SHADOW='||(SELECT count(*) FROM customer_keys)
|| ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM dim_customer_p d WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=d.customer_key))
|| ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM customer_keys k WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=k.customer_key));
""", tuples=True).stdout.strip()
rec(kind="concurrent", step="copy_20k_during_dim_insert_50k", version="19.0", wall_ms=round(wall, 3),
    copy_rc=copy_out["r"].returncode, insert_rc=ins_out[0].returncode if ins_out else None, state=drift2)

# cleanup extra dim keys
psql("19.0", "DROP TABLE IF EXISTS fact_sales;")
psql("19.0", "DELETE FROM dim_customer_p WHERE customer_key >= 3000001;")
drift3 = psql("19.0", """
SELECT 'DIM='||(SELECT count(*) FROM dim_customer_p)
|| ' SHADOW='||(SELECT count(*) FROM customer_keys)
|| ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM dim_customer_p d WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=d.customer_key))
|| ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM customer_keys k WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=k.customer_key));
""", tuples=True).stdout.strip()
rec(kind="concurrent", step="drift_after_cleanup", version="19.0", state=drift3)

# 20M only if we still have budget and space: n=1, 19.0 A vs B
BUDGET_S = 45 * 60  # leave room; skip 20M if already long
if time.time() - t0 < BUDGET_S and (os.path.getsize(CSV5) * 4 < 2_000_000_000):
    csv20 = f"{DATA}/sales_20m.csv"
    if not os.path.exists(csv20):
        rec(kind="setup", step="generate_20m_start", version="19.0")
        psql("19.0", f"""
        SELECT setseed(0.44);
        COPY (
          SELECT g AS sale_id,
                 20200101 + (random()*3652)::int,
                 1 + (random()*999)::int,
                 1 + (random()*99999)::int,
                 1 + (random()*1999999)::bigint,
                 1 + (random()*9)::int,
                 round((random()*500)::numeric, 2)
          FROM generate_series(1, 20000000) g
        ) TO '{csv20}' WITH (FORMAT csv);
        """)
        rec(kind="setup", step="generate_20m_done", bytes=os.path.getsize(csv20))
    # n=1 only
    for var, parent in [("A_partref8_20m", "dim_customer_p"), ("B_shadow_20m", "customer_keys")]:
        ms, n = copy_ms("19.0", ddl_fk(parent), csv20)
        rec(kind="load", variant=var, version="19.0", rows=n, batch=20000000, load="copy",
            parent=parent, parts=8 if "partref" in var else 0,
            strategy="hash" if "partref" in var else "shadow", rep=0, ms=ms, note="n=1, optional 20M")
else:
    rec(kind="setup", step="skip_20m", reason="over_time_budget_or_space", elapsed_s=round(time.time()-t0, 1))

# ---------- 18.7 key cells: 5M B shadow, 5M plain (have partref), 4-FK shadow ----------
use("18.7")
ensure_shadow("18.7", "customer_keys", "dim_customer")
cells18 = []
for var, parent, parts, strat, fks in [
    ("B_shadow", "customer_keys", 0, "shadow", 1),
    ("plain_parent", "dim_customer", 0, "plain", 1),
    ("fk4_shadow", "customer_keys", 0, "shadow", 4),
    ("fk4_plain", "dim_customer", 0, "plain", 4),
    ("A_partref8", "dim_customer_p", 8, "hash", 1),  # same-run 18.7 partref for fairness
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

if cur:
    pgctl(cur, "stop")
    cur = None
OUT.close()
print("ARTICLE_BENCH_DONE", flush=True)
