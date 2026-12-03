#!/usr/bin/env python3
"""Statement-level shadow triggers vs per-row, plus concurrent ETL. PG 19.0, n=3 where feasible."""
import subprocess, re, json, time, os, threading, signal
from collections import defaultdict

B = "/workspace/linkedin/bench-2026-12-03"
D = "/tmp/b1203"
DATA = f"{D}/data"
PORT = 54190
BIN = f"{B}/pg-19.0/bin"
COLS = ("sale_id bigint, date_key int, store_key int, product_key int, "
        "customer_key bigint, qty int, amount numeric(12,2)")
CSV100 = f"{DATA}/sales_100k.csv"
OUT = open(f"{B}/logs/runs_triggers_etl.jsonl", "w")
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
        # kill the backend if still running
        try:
            subprocess.run(cmd[:1] + [f"{BIN}/psql", "-X", "-t", "-A", "-p", str(PORT), "-h", "/tmp", "-d", "bench",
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
    """Drop fact, disable triggers, delete keys >= 3000001, rebuild shadow, re-enable later by caller."""
    psql("""
    DROP TABLE IF EXISTS fact_sales;
    ALTER TABLE dim_customer_p DISABLE TRIGGER USER;
    """)
    # also disable on partitions if any user triggers were attached there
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

ROW_SQL = r"""
CREATE OR REPLACE FUNCTION customer_keys_ins() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO customer_keys VALUES (NEW.customer_key);
  RETURN NEW;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_del() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM customer_keys WHERE customer_key = OLD.customer_key;
  RETURN OLD;
END;
$$;
CREATE OR REPLACE FUNCTION customer_keys_upd() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.customer_key IS DISTINCT FROM OLD.customer_key THEN
    DELETE FROM customer_keys WHERE customer_key = OLD.customer_key;
    INSERT INTO customer_keys VALUES (NEW.customer_key);
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER trg_ck_ins AFTER INSERT ON dim_customer_p
  FOR EACH ROW EXECUTE FUNCTION customer_keys_ins();
CREATE TRIGGER trg_ck_del AFTER DELETE ON dim_customer_p
  FOR EACH ROW EXECUTE FUNCTION customer_keys_del();
CREATE TRIGGER trg_ck_upd AFTER UPDATE OF customer_key ON dim_customer_p
  FOR EACH ROW EXECUTE FUNCTION customer_keys_upd();
"""

STMT_PARENT_SQL = r"""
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
  DELETE FROM customer_keys k USING old_rows o
    WHERE k.customer_key = o.customer_key
      AND o.customer_key IS DISTINCT FROM (SELECT n.customer_key FROM new_rows n WHERE n.customer_key = n.customer_key LIMIT 0);
  -- set-based: remove old keys that changed, add new keys
  DELETE FROM customer_keys k
   USING old_rows o
   WHERE k.customer_key = o.customer_key
     AND NOT EXISTS (SELECT 1 FROM new_rows n WHERE n.customer_key = o.customer_key AND n.ctid = o.ctid);
  INSERT INTO customer_keys
  SELECT n.customer_key FROM new_rows n
  WHERE NOT EXISTS (SELECT 1 FROM old_rows o WHERE o.customer_key = n.customer_key);
  -- The two statements above are not reliable for a paired UPDATE (no join key).
  -- Use a simpler form: delete all OLD keys, insert all NEW keys.
  RETURN NULL;
END;
$$;
"""

# Simpler, correct UPDATE maintenance: delete OLD keys, insert NEW keys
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

def stmt_on_partitions_sql():
    parts = []
    for i in range(8):
        t = f"dim_customer_p_{i}"
        parts.append(f"""
CREATE TRIGGER trg_ck_ins_stmt AFTER INSERT ON {t}
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_ins_stmt();
CREATE TRIGGER trg_ck_del_stmt AFTER DELETE ON {t}
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_del_stmt();
CREATE TRIGGER trg_ck_upd_stmt AFTER UPDATE ON {t}
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION customer_keys_upd_stmt();
""")
    return "\n".join(parts)

# ----- start -----
pgctl("start")
psql("ALTER SYSTEM SET log_lock_waits = on; ALTER SYSTEM SET deadlock_timeout = '1s'; SELECT pg_reload_conf();")
# ensure base shadow exists and is in sync
psql("""
CREATE TABLE IF NOT EXISTS customer_keys (customer_key bigint PRIMARY KEY);
""")
cleanup_temp()
# after cleanup triggers are disabled; we'll install a known set
drop_all_ck_triggers()
# write SQL files as run
open(f"{SQLDIR}/01_row_triggers.sql", "w").write(ROW_SQL)
open(f"{SQLDIR}/02_stmt_functions.sql", "w").write(STMT_FUNCS_SQL)
open(f"{SQLDIR}/03_stmt_on_parent.sql", "w").write(STMT_ON_PARENT)
open(f"{SQLDIR}/04_stmt_on_partitions.sql", "w").write(stmt_on_partitions_sql())

# Can we put transition-table statement triggers on the partitioned parent?
psql(STMT_FUNCS_SQL)
r = psql(STMT_ON_PARENT, check=False)
parent_ok = r.returncode == 0
rec(kind="setup", step="stmt_triggers_on_parent", ok=parent_ok,
    err=(r.stderr or "").strip()[-500:],
    note="transition tables on partitioned parent")
if parent_ok:
    stmt_target = "parent"
    # leave them on parent; drop before switching modes later
    drop_all_ck_triggers()
else:
    r2 = psql(stmt_on_partitions_sql(), check=False)
    rec(kind="setup", step="stmt_triggers_on_partitions", ok=r2.returncode == 0,
        err=(r2.stderr or "").strip()[-500:],
        note="fallback if parent rejected transition tables")
    if r2.returncode != 0:
        raise SystemExit("statement-level transition-table triggers failed on parent and partitions:\n" + (r2.stderr or ""))
    stmt_target = "partitions"
    drop_all_ck_triggers()

def install_row():
    drop_all_ck_triggers()
    psql(ROW_SQL)

def install_stmt():
    drop_all_ck_triggers()
    psql(STMT_FUNCS_SQL)
    if stmt_target == "parent":
        psql(STMT_ON_PARENT)
    else:
        psql(stmt_on_partitions_sql())

# ========== 100k inserts, per-row vs statement, n=3 ==========
# insert new keys then delete them (cleanup without timing delete here)
for mode, installer in [("row", install_row), ("stmt", install_stmt)]:
    installer()
    for rep in range(3):
        lo, hi = 3000001 + rep * 100000, 3100000 + rep * 100000
        r, ms = timed(f"INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series({lo}, {hi}) g;")
        rec(kind="dim_insert_100k", mode=mode, stmt_target=stmt_target, rep=rep, ms=ms[0], rows=100000,
            drift=drift())
        # drop those keys with whatever is installed; stmt should be fast; if row, disable for cleanup of this block after all 3
    # cleanup this mode's 300k keys without measuring
    if mode == "row":
        # avoid the slow row delete
        cleanup_temp()
        installer()  # no: cleanup disables triggers. Just rebuild, then next mode installs.
        # triggers disabled; data clean
    else:
        r, ms = timed("DELETE FROM dim_customer_p WHERE customer_key BETWEEN 3000001 AND 3300000;")
        rec(kind="cleanup_delete_after_inserts", mode=mode, ms=ms[0] if ms else None, drift=drift())

# ========== 200k delete, keys not in fact ==========
# insert 200k temp keys first with stmt triggers (fast), then delete
install_stmt()
psql("INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series(5000001, 5200000) g;")
rec(kind="setup", step="seed_200k_for_delete", drift=drift(), rows=200000)
for rep in range(3):
    # re-seed if previous delete removed them (rep 0 has them; after delete we re-insert)
    ntmp = int(psql("SELECT count(*) FROM dim_customer_p WHERE customer_key BETWEEN 5000001 AND 5200000;", tuples=True).stdout.strip())
    if ntmp != 200000:
        psql("INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series(5000001, 5200000) g;")
    r, ms = timed("DELETE FROM dim_customer_p WHERE customer_key BETWEEN 5000001 AND 5200000;")
    rec(kind="dim_delete_200k", mode="stmt", stmt_target=stmt_target, rep=rep, ms=ms[0], rows=200000,
        returncode=r.returncode, drift=drift())

# per-row 200k delete, n=1, 10 minute cap
install_stmt()
psql("INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series(5000001, 5200000) g;")
install_row()
TIMEOUT = 600
r, ms = timed("DELETE FROM dim_customer_p WHERE customer_key BETWEEN 5000001 AND 5200000;", timeout=TIMEOUT, check=False)
timed_out = r.returncode == -9 or "TIMEOUT" in (r.stderr or "")
rec(kind="dim_delete_200k", mode="row", rep=0, ms=(ms[0] if ms else None), rows=200000,
    returncode=r.returncode, timed_out=timed_out, timeout_s=TIMEOUT,
    err=(r.stderr or "").strip()[-300:], drift=drift() if not timed_out else "not_checked_during_timeout",
    note="n=1, 10-minute cap; keys not referenced by fact")
if timed_out:
    cleanup_temp()
else:
    rec(kind="dim_delete_200k_row_finished", drift=drift())
    cleanup_temp()

# ========== in-use key delete still rejected (stmt triggers) ==========
install_stmt()
# rebuild shadow if cleanup left triggers disabled
nsh = int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip())
if nsh != 2000000:
    psql("TRUNCATE customer_keys; INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;")
psql(f"""
DROP TABLE IF EXISTS fact_sales;
CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES customer_keys);
COPY fact_sales FROM '{CSV100}' WITH (FORMAT csv);
""")
one_key = psql("SELECT customer_key FROM fact_sales LIMIT 1;", tuples=True).stdout.strip()
r = psql(f"DELETE FROM dim_customer_p WHERE customer_key = {one_key};", check=False)
state = psql(f"""
SELECT 'IN_DIM='||EXISTS (SELECT 1 FROM dim_customer_p WHERE customer_key={one_key})
|| ' IN_SHADOW='||EXISTS (SELECT 1 FROM customer_keys WHERE customer_key={one_key})
|| ' IN_FACT='||EXISTS (SELECT 1 FROM fact_sales WHERE customer_key={one_key});
""", tuples=True).stdout.strip()
rec(kind="delete_in_use_key", mode="stmt", stmt_target=stmt_target, key=one_key,
    rejected=r.returncode != 0, returncode=r.returncode,
    err=(r.stderr or "").strip()[-400:], state=state, drift=drift(), orphans=orphans())
psql("DROP TABLE IF EXISTS fact_sales;")

# key UPDATE on unused keys (stmt): swap two temp keys in and out
psql("INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series(6000001, 6000010) g;")
r, ms = timed("""
UPDATE dim_customer_p SET customer_key = customer_key + 100 WHERE customer_key BETWEEN 6000001 AND 6000010;
""")
rec(kind="dim_update_10_keys", mode="stmt", ms=ms[0] if ms else None, returncode=r.returncode,
    err=(r.stderr or "").strip()[-300:], drift=drift())
# cleanup those
# after update keys are 6000101-6000110
cleanup_temp()
install_stmt()
nsh = int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip())
if nsh != 2000000:
    psql("TRUNCATE customer_keys; INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;")
rec(kind="setup", step="resync_before_etl", drift=drift(), shadow_rows=int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip()))

# ========== concurrent ETL ==========
# 3 rounds x 8 batches of 100k, two modes: shadow FK vs partitioned-parent FK
# other session: dim inserts, updates (non-key and key on unused), deletes of unused keys
LOG_MARK = f"{B}/logs/server-19.0.log"
def log_len():
    try:
        return os.path.getsize(LOG_MARK)
    except OSError:
        return 0

def dim_worker(stop, stats):
    # unique key space 7000001+
    base = 7000001
    k = 0
    while not stop.is_set():
        lo = base + k * 500
        hi = lo + 499
        k += 1
        ins = psql(f"INSERT INTO dim_customer_p SELECT g, 'tmp_'||g, 'seg_0' FROM generate_series({lo}, {hi}) g;", check=False)
        stats["inserts"] += 1
        if ins.returncode:
            stats["insert_err"] += 1
            stats["insert_errs"].append((ins.stderr or "")[-200:])
            if "deadlock" in (ins.stderr or "").lower():
                stats["deadlocks"] += 1
        # non-key update on a slice of brand-new keys
        upd = psql(f"UPDATE dim_customer_p SET name = name || '_u' WHERE customer_key BETWEEN {lo} AND {lo+50};", check=False)
        stats["updates"] += 1
        if upd.returncode:
            stats["update_err"] += 1
            if "deadlock" in (upd.stderr or "").lower():
                stats["deadlocks"] += 1
        # key update on unused keys (may move partitions)
        kupd = psql(f"UPDATE dim_customer_p SET customer_key = customer_key + 2000000 WHERE customer_key BETWEEN {lo+100} AND {lo+110};", check=False)
        stats["key_updates"] += 1
        if kupd.returncode:
            stats["key_update_err"] += 1
            stats["key_update_errs"].append((kupd.stderr or "")[-200:])
            if "deadlock" in (kupd.stderr or "").lower():
                stats["deadlocks"] += 1
        # delete unused keys that should not be in fact (the inserted range, except those key-updated away)
        dele = psql(f"DELETE FROM dim_customer_p WHERE customer_key BETWEEN {lo} AND {lo+200};", check=False)
        stats["deletes"] += 1
        if dele.returncode:
            stats["delete_err"] += 1
            stats["delete_errs"].append((dele.stderr or "")[-200:])
            if "deadlock" in (dele.stderr or "").lower():
                stats["deadlocks"] += 1

def run_etl(mode, n_rounds=3, n_batches=8):
    # mode: shadow or partref
    install_stmt()  # dim sync always stmt during ETL (the fix under test)
    # leftover 7xxxxxx keys from a previous round
    cleanup_temp()
    install_stmt()
    psql("TRUNCATE customer_keys; INSERT INTO customer_keys SELECT customer_key FROM dim_customer_p;")
    parent = "customer_keys" if mode == "shadow" else "dim_customer_p"
    psql(f"""
    DROP TABLE IF EXISTS fact_sales;
    CREATE TABLE fact_sales({COLS}, CONSTRAINT fk_cust FOREIGN KEY (customer_key) REFERENCES {parent});
    CHECKPOINT;
    """)
    # enable lock wait logging already on
    all_batch_ms = []
    deadlocks_copy = 0
    copy_errs = []
    for rnd in range(n_rounds):
        stop = threading.Event()
        stats = defaultdict(int)
        stats["insert_errs"] = []
        stats["delete_errs"] = []
        stats["key_update_errs"] = []
        mark = log_len()
        th = threading.Thread(target=dim_worker, args=(stop, stats))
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
        # sample lock waits from the log since mark
        waits = 0
        dead_log = 0
        try:
            with open(LOG_MARK, "r", errors="replace") as f:
                f.seek(mark)
                chunk = f.read()
            waits = chunk.count("still waiting for") + chunk.count("LOG:  process") and chunk.lower().count("lock")
            # cleaner count:
            waits = len(re.findall(r"still waiting for (Share|Exclusive|RowExclusive|ShareRowExclusive|AccessExclusive|RowShare)Lock", chunk))
            if waits == 0:
                waits = chunk.count("still waiting for")
            dead_log = chunk.lower().count("deadlock detected")
        except Exception as e:
            chunk = str(e)
        rec(kind="etl_round", mode=mode, round=rnd, n_batches=n_batches,
            dim_stats={kk: (vv if not isinstance(vv, list) else vv[:5]) for kk, vv in stats.items()
                       if kk not in ("insert_errs", "delete_errs", "key_update_errs") or vv},
            dim_insert_errs=stats["insert_errs"][:3],
            dim_delete_errs=stats["delete_errs"][:3],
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
        copy_errs=copy_errs[:5], drift=drift(), orphans=orphans(),
        fact_rows=int(psql("SELECT count(*) FROM fact_sales;", tuples=True).stdout.strip() or 0))

run_etl("shadow")
# cleanup temp dim keys, keep going
run_etl("partref")

# final resync report
# after partref ETL, cleanup temp keys
cleanup_temp()
rec(kind="final", drift=drift(), orphans=orphans(),
    dim=int(psql("SELECT count(*) FROM dim_customer_p;", tuples=True).stdout.strip()),
    shadow=int(psql("SELECT count(*) FROM customer_keys;", tuples=True).stdout.strip()))

# persist the exact SQL used
open(f"{SQLDIR}/05_drift_orphan.sql", "w").write("""
SELECT 'DIM='||(SELECT count(*) FROM dim_customer_p)
|| ' SHADOW='||(SELECT count(*) FROM customer_keys)
|| ' DIM_NOT_IN_SHADOW='||(SELECT count(*) FROM (SELECT customer_key FROM dim_customer_p EXCEPT SELECT customer_key FROM customer_keys) s)
|| ' SHADOW_NOT_IN_DIM='||(SELECT count(*) FROM (SELECT customer_key FROM customer_keys EXCEPT SELECT customer_key FROM dim_customer_p) s);

SELECT 'FACT='||(SELECT count(*) FROM fact_sales)
|| ' ORPHAN_VS_SHADOW='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM customer_keys k WHERE k.customer_key=f.customer_key))
|| ' ORPHAN_VS_DIM='||(SELECT count(*) FROM fact_sales f WHERE NOT EXISTS (SELECT 1 FROM dim_customer_p d WHERE d.customer_key=f.customer_key));
""")

pgctl("stop")
OUT.close()
print("TRIGGERS_ETL_DONE", flush=True)
