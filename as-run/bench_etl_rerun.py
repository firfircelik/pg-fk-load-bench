#!/usr/bin/env python3
"""Rerun concurrent ETL with disjoint dim key ranges, safer UPDATE trigger, and an in-use non-key update test. PG 19.0 only."""
import subprocess, re, json, time, os, threading
from collections import defaultdict

B = "/workspace/linkedin/bench-2026-12-03"
D = "/tmp/b1203"
DATA = f"{D}/data"
PORT = 54190
BIN = f"{B}/pg-19.0/bin"
COLS = ("sale_id bigint, date_key int, store_key int, product_key int, "
        "customer_key bigint, qty int, amount numeric(12,2)")
CSV100 = f"{DATA}/sales_100k.csv"
OUT = open(f"{B}/logs/runs_etl_rerun.jsonl", "w")
SQLDIR = f"{B}/sql_as_run"
os.makedirs(SQLDIR, exist_ok=True)
t0 = time.time()

def rec(**k):
    k["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    k["elapsed_s"] = round(time.time() - t0, 1)
    line = json.dumps(k)
    print(line, flush=True)
    OUT.write(line + "\n")
    OUT.flush()

def pgctl(a):
    subprocess.run([f"{BIN}/pg_ctl", "-D", f"{D}/data-19.0", "-l", f"{B}/logs/server-19.0.log", "-w", a],
                   check=True, capture_output=True)

def psql(sql, check=True, tuples=False, timeout=None):
    cmd = [f"{BIN}/psql", "-X", "-v", "ON_ERROR_STOP=1", "-p", str(PORT), "-h", "/tmp", "-d", "bench"]
    if tuples:
        cmd.extend(["-t", "-A"])
    try:
        r = subprocess.run(cmd, input=sql, text=True, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired as e:
        try:
            subprocess.run(
                [f"{BIN}/psql", "-X", "-t", "-A", "-p", str(PORT), "-h", "/tmp", "-d", "bench",
                 "-c", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='bench' AND pid <> pg_backend_pid() AND state <> 'idle';"],
                capture_output=True, timeout=15)
        except Exception:
            pass
        rec(kind="timeout", timeout_s=timeout, sql=sql[:180])
        class T:
            returncode = -9
            stdout = e.stdout or ""
            stderr = (e.stderr or "") + f"\nTIMEOUT after {timeout}s"
        return T()
    if check and r.returncode:
        raise SystemExit(f"PSQL failed:\n{r.stderr}\nSQL was:\n{sql[:600]}")
    return r

def timed(sql, timeout=None, check=True):
    r = psql("\\timing on\n" + sql + "\n\\timing off\n", check=check, timeout=timeout)
    ms = [float(x) for x in re.findall(r"Time: ([\d.]+) ms", r.stdout or "")]
    return r, ms

def drift():
    return psql("""
    SELECT 'DIM='||(SELECT count(*) FROM dim_customer_p)
    || ' SHADOW='||(SELECT count(*) FROM customer_keys)
    || ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM (SELECT customer_key FROM dim_customer_p EXCEPT SELECT customer_key FROM customer_keys) s)
    || ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM (SELECT customer_key FROM customer_keys EXCEPT SELECT customer_key FROM dim_customer_p) s);
    """, tuples=True).stdout.strip()

def orphans():
    exists = psql("SELECT to_regclass('fact_sales') IS NOT NULL;", tuples=True).stdout.strip()
    if exists != "t":
        return "NO_FACT"
    return psql("""
    SELECT 'FACT='||(SELECT count(*) FROM fact_sales)
    || ' ORPHAN_VS_SHADOW='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=f.customer_key))
    || ' ORPHAN_VS_DIM='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=f.customer_key));
    """, tuples=True).stdout.strip()

def cleanup_temp():
    psql("""
    DROP TABLE IF EXISTS fact_sales;
    ALTER TABLE dim_customer_p DISABLE TRIGGER USER;
    """)
    for i in range(8):
        psql(f"ALTER TABLE dim_customer_p_{i} DISABLE TRIGGER USER;")
    psql("""
    DELETE FROM dim_customer_p WHERE customer_key >= 3000001;
    TRUNCATE customer_keys;
    INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;
    """)

def drop_all_ck_triggers():
    psql("""
    DROP TRIGGER IF EXISTS trg_ck_ins ON dim_customer_p;
    DROP TRIGGER IF EXISTS trg_ck_del ON dim_customer_p;
    DROP TRIGGER IF EXISTS trg_ck_upd ON dim_customer_p;
    DROP TRIGGER IF EXISTS trg_ck_ins_stmt ON dim_customer_p;
    DROP TRIGGER IF EXISTS trg_ck_del_stmt ON dim_customer_p;
    DROP TRIGGER IF EXISTS trg_ck_upd_stmt ON dim_customer_p;
    """)
    for i in range(8):
        psql(f"""
        DROP TRIGGER IF EXISTS trg_ck_ins ON dim_customer_p_{i};
        DROP TRIGGER IF EXISTS trg_ck_del ON dim_customer_p_{i};
        DROP TRIGGER IF EXISTS trg_ck_upd ON dim_customer_p_{i};
        DROP TRIGGER IF EXISTS trg_ck_ins_stmt ON dim_customer_p_{i};
        DROP TRIGGER IF EXISTS trg_ck_del_stmt ON dim_customer_p_{i};
        DROP TRIGGER IF EXISTS trg_ck_upd_stmt ON dim_customer_p_{i};
        """)
    for i in range(8):
        psql(f"ALTER TABLE dim_customer_p_{i} ENABLE TRIGGER USER;")
    psql("ALTER TABLE dim_customer_p ENABLE TRIGGER USER;")

STMT_FUNCS_SQL = r"""
CREATE OR REPLACE FUNCTION customer_keys_ins_stmt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO customer_keys SELECT customer_key FROM new_rows;
  RETURN NULL;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_del_stmt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM customer_keys k USING old_rows o WHERE k.customer_key = o.customer_key;
  RETURN NULL;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_upd_stmt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- Only move keys that actually changed. A non-key update must not
  -- delete/reinsert the shadow row (which would conflict with an in-use fact FK).
  DELETE FROM customer_keys k
  USING old_rows o
  WHERE k.customer_key = o.customer_key
    AND NOT EXISTS (
      SELECT 1 FROM new_rows n WHERE n.customer_key = o.customer_key
    );
  INSERT INTO customer_keys
  SELECT n.customer_key FROM new_rows n
  WHERE NOT EXISTS (
    SELECT 1 FROM old_rows o WHERE o.customer_key = n.customer_key
  )
  ON CONFLICT (customer_key) DO NOTHING;
  RETURN NULL;
END;
$$;
"""

STMT_ON_PARENT = """
CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON dim_customer_p
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON dim_customer_p
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON dim_customer_p
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();
"""

def install_stmt():
    drop_all_ck_triggers()
    psql(STMT_FUNCS_SQL)
    psql(STMT_ON_PARENT)

class KeySpace:
    """Monotonic unused-key allocator. Never reuse a range in one ETL run."""
    def __init__(self, start=7000001):
        self.n = start
        self.lock = threading.Lock()
    def alloc(self, n):
        with self.lock:
            lo = self.n
            self.n += n
            return lo, lo + n - 1

# ----- start -----
pgctl("start")
psql("ALTER SYSTEM SET log_lock_waits = on; ALTER SYSTEM SET deadlock_timeout = '1s'; SELECT pg_reload_conf();")
psql("CREATE TABLE IF NOT EXISTS customer_keys (customer_key bigint PRIMARY KEY);")
cleanup_temp()
drop_all_ck_triggers()
install_stmt()
# resync after enable
nsh = int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip())
if nsh != 2000000:
    psql("TRUNCATE customer_keys; INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;")
rec(kind="setup", step="ready", drift=drift(),
    shadow_rows=int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip()),
    note="safer stmt UPDATE function; disjoint ETL key ranges")

open(f"{SQLDIR}/02_stmt_functions.sql", "w").write(STMT_FUNCS_SQL)
open(f"{SQLDIR}/03_stmt_on_parent.sql", "w").write(STMT_ON_PARENT)
open(f"{SQLDIR}/06_safer_upd_stmt.sql", "w").write(STMT_FUNCS_SQL)

# ========== non-key update of an in-use dim row ==========
psql(f"""
DROP TABLE IF EXISTS fact_sales;
CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES customer_keys);
COPY fact_sales FROM '{CSV100}' WITH (FORMAT csv);
""")
one_key = psql("SELECT customer_key FROM fact_sales LIMIT 1;", tuples=True).stdout.strip()
before = psql(f"""
SELECT ctid::text || '|' || xmin::text || '|' || customer_key::text
FROM customer_keys WHERE customer_key = {one_key};
""", tuples=True).stdout.strip()
name_before = psql(f"SELECT name FROM dim_customer_p WHERE customer_key = {one_key};", tuples=True).stdout.strip()
r, ms = timed(f"UPDATE dim_customer_p SET name = name || '_nk' WHERE customer_key = {one_key};")
after = psql(f"""
SELECT ctid::text || '|' || xmin::text || '|' || customer_key::text
FROM customer_keys WHERE customer_key = {one_key};
""", tuples=True).stdout.strip()
name_after = psql(f"SELECT name FROM dim_customer_p WHERE customer_key = {one_key};", tuples=True).stdout.strip()
state = psql(f"""
SELECT 'IN_DIM='||EXISTS (SELECT 1 FROM dim_customer_p WHERE customer_key={one_key})
|| ' IN_SHADOW='||EXISTS (SELECT 1 FROM customer_keys WHERE customer_key={one_key})
|| ' IN_FACT='||EXISTS (SELECT 1 FROM fact_sales WHERE customer_key={one_key});
""", tuples=True).stdout.strip()
# restore name so later tests are not coupled to the suffix
psql(f"UPDATE dim_customer_p SET name = '{name_before}' WHERE customer_key = {one_key};")
name_restored_shadow = psql(f"""
SELECT ctid::text || '|' || xmin::text || '|' || customer_key::text
FROM customer_keys WHERE customer_key = {one_key};
""", tuples=True).stdout.strip()
rec(kind="nonkey_update_in_use",
    key=one_key,
    ok=(r.returncode == 0),
    returncode=r.returncode,
    ms=(ms[0] if ms else None),
    err=(r.stderr or "").strip()[-300:],
    name_changed=(name_after != name_before and name_after.startswith(name_before)),
    name_before=name_before,
    name_after=name_after,
    shadow_before=before,
    shadow_after=after,
    shadow_unchanged=(before == after and before != ""),
    shadow_after_name_restore=name_restored_shadow,
    restore_also_unchanged=(before == name_restored_shadow and before != ""),
    state=state,
    drift=drift(),
    orphans=orphans(),
    note="safer UPDATE function must succeed and must not churn the shadow row")
psql("DROP TABLE IF EXISTS fact_sales;")

# ========== concurrent ETL ==========
LOG_MARK = f"{B}/logs/server-19.0.log"

def log_len():
    try:
        return os.path.getsize(LOG_MARK)
    except OSError:
        return 0

def dim_worker(stop, stats, keys):
    while not stop.is_set():
        lo, hi = keys.alloc(500)
        ins = psql(
            f"INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series({lo}, {hi}) g;",
            check=False)
        stats["inserts"] += 1
        if ins.returncode:
            stats["insert_err"] += 1
            stats["insert_errs"].append((ins.stderr or "")[-200:])
            if "deadlock" in (ins.stderr or "").lower():
                stats["deadlocks"] += 1
        else:
            stats["inserts_ok"] += 1
        upd = psql(
            f"UPDATE dim_customer_p SET name = name || '_u' WHERE customer_key BETWEEN {lo} AND {lo+50};",
            check=False)
        stats["updates"] += 1
        if upd.returncode:
            stats["update_err"] += 1
            stats["update_errs"].append((upd.stderr or "")[-200:])
            if "deadlock" in (upd.stderr or "").lower():
                stats["deadlocks"] += 1
        else:
            stats["updates_ok"] += 1
        # move 11 unused keys to a fresh disjoint destination range
        dlo, dhi = keys.alloc(11)
        kupd = psql(
            f"UPDATE dim_customer_p SET customer_key = customer_key - {lo+100} + {dlo} "
            f"WHERE customer_key BETWEEN {lo+100} AND {lo+110};",
            check=False)
        stats["key_updates"] += 1
        if kupd.returncode:
            stats["key_update_err"] += 1
            stats["key_update_errs"].append((kupd.stderr or "")[-200:])
            if "deadlock" in (kupd.stderr or "").lower():
                stats["deadlocks"] += 1
        else:
            stats["key_updates_ok"] += 1
        dele = psql(
            f"DELETE FROM dim_customer_p WHERE customer_key BETWEEN {lo} AND {lo+200};",
            check=False)
        stats["deletes"] += 1
        if dele.returncode:
            stats["delete_err"] += 1
            stats["delete_errs"].append((dele.stderr or "")[-200:])
            if "deadlock" in (dele.stderr or "").lower():
                stats["deadlocks"] += 1
        else:
            stats["deletes_ok"] += 1

def run_etl(mode, n_rounds=3, n_batches=8):
    cleanup_temp()
    install_stmt()
    nsh = int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip())
    if nsh != 2000000:
        psql("TRUNCATE customer_keys; INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;")
    parent = "customer_keys" if mode == "shadow" else "dim_customer_p"
    # fresh key space per mode (cleanup already dropped >= 3000001)
    keys = KeySpace(start=7000001 if mode == "shadow" else 8000001)
    rec(kind="setup", step="etl_start", mode=mode, parent=parent, drift=drift(),
        key_start=keys.n)
    psql(f"""
    DROP TABLE IF EXISTS fact_sales;
    CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES {parent});
    CHECKPOINT;
    """)
    all_batch_ms = []
    deadlocks_copy = 0
    copy_errs = []
    dim_tot = defaultdict(int)
    for rnd in range(n_rounds):
        stop = threading.Event()
        stats = defaultdict(int)
        for name in ("insert_errs", "delete_errs", "key_update_errs", "update_errs"):
            stats[name] = []
        mark = log_len()
        key_at_round = keys.n
        th = threading.Thread(target=dim_worker, args=(stop, stats, keys))
        th.start()
        time.sleep(0.05)
        for b in range(n_batches):
            r, ms = timed(f"COPY fact_sales FROM '{CSV100}' WITH (FORMAT csv);", check=False)
            if r.returncode == 0 and ms:
                all_batch_ms.append(ms[0])
                rec(kind="etl_batch", mode=mode, round=rnd, batch=b, ms=ms[0], ok=True)
            else:
                err = (r.stderr or "").strip()[-300:]
                copy_errs.append(err)
                if "deadlock" in err.lower():
                    deadlocks_copy += 1
                rec(kind="etl_batch", mode=mode, round=rnd, batch=b, ms=(ms[0] if ms else None),
                    ok=False, returncode=r.returncode, err=err)
        stop.set()
        th.join(timeout=120)
        waits = 0
        dead_log = 0
        try:
            with open(LOG_MARK, "r", errors="replace") as f:
                f.seek(mark)
                chunk = f.read()
            waits = len(re.findall(r"still waiting for (Share|Exclusive|RowExclusive|AccessExclusive|RowShare)Lock", chunk))
            if waits == 0:
                waits = chunk.count("still waiting for")
            dead_log = chunk.lower().count("deadlock detected")
        except Exception:
            chunk = ""
        for k in ("inserts", "inserts_ok", "insert_err", "updates", "updates_ok", "update_err",
                  "key_updates", "key_updates_ok", "key_update_err",
                  "deletes", "deletes_ok", "delete_err", "deadlocks"):
            dim_tot[k] += stats[k]
        rec(kind="etl_round", mode=mode, round=rnd, n_batches=n_batches,
            key_start=key_at_round, key_end=keys.n,
            dim_inserts=stats["inserts"], dim_inserts_ok=stats["inserts_ok"], dim_insert_err=stats["insert_err"],
            dim_updates=stats["updates"], dim_updates_ok=stats["updates_ok"], dim_update_err=stats["update_err"],
            dim_key_updates=stats["key_updates"], dim_key_updates_ok=stats["key_updates_ok"], dim_key_update_err=stats["key_update_err"],
            dim_deletes=stats["deletes"], dim_deletes_ok=stats["deletes_ok"], dim_delete_err=stats["delete_err"],
            dim_deadlocks=stats["deadlocks"],
            dim_insert_errs=stats["insert_errs"][:3],
            dim_update_errs=stats["update_errs"][:3],
            dim_delete_errs=stats["delete_errs"][:3],
            dim_key_update_errs=stats["key_update_errs"][:3],
            lock_waits_logged=waits, deadlocks_in_log=dead_log)
    all_batch_ms.sort()
    def pct(p):
        if not all_batch_ms:
            return None
        i = min(len(all_batch_ms) - 1, max(0, int(round((p / 100.0) * (len(all_batch_ms) - 1)))))
        return all_batch_ms[i]
    med = all_batch_ms[len(all_batch_ms)//2] if all_batch_ms else None
    rec(kind="etl_summary", mode=mode, n_ok=len(all_batch_ms), n_err=len(copy_errs),
        deadlocks_copy=deadlocks_copy, batch_ms=all_batch_ms,
        median_ms=med, p95_ms=pct(95), min_ms=(all_batch_ms[0] if all_batch_ms else None),
        max_ms=(all_batch_ms[-1] if all_batch_ms else None),
        copy_errs=copy_errs[:5],
        dim_totals=dict(dim_tot),
        drift=drift(), orphans=orphans(),
        fact_rows=int(psql("SELECT count(*) FROM fact_sales;", tuples=True).stdout.strip() or 0))

run_etl("shadow")
run_etl("partref")

cleanup_temp()
rec(kind="final", drift=drift(), orphans=orphans(),
    dim=int(psql("SELECT count(*) FROM dim_customer_p;", tuples=True).stdout.strip()),
    shadow=int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip()))

pgctl("stop")
OUT.close()
print("ETL_RERUN_DONE", flush=True)
