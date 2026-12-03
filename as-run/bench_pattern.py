# Incremental-load alternatives: (a) set-based orphan check on staging, (b) COPY into fact with FKs NOT ENFORCED,
# (c) ALTER TABLE ADD FOREIGN KEY on a fact that already holds 2 batches (10M rows).
import subprocess, random, re, json, time, sys
sys.argv=[sys.argv[0]]
exec(open("/workspace/linkedin/bench-2026-12-03/bench.py").read().split("reps=int")[0])
FKS="FOREIGN KEY (date_key) REFERENCES dim_date NOT ENFORCED, FOREIGN KEY (store_key) REFERENCES dim_store NOT ENFORCED, FOREIGN KEY (product_key) REFERENCES dim_product NOT ENFORCED, FOREIGN KEY (customer_key) REFERENCES dim_customer NOT ENFORCED"
ORPHAN=("SELECT 'ORPH='||count(*) FROM stage_sales s WHERE NOT EXISTS (SELECT 1 FROM dim_date d WHERE d.date_key=s.date_key)"
        " OR NOT EXISTS (SELECT 1 FROM dim_store d WHERE d.store_key=s.store_key)"
        " OR NOT EXISTS (SELECT 1 FROM dim_product d WHERE d.product_key=s.product_key)"
        " OR NOT EXISTS (SELECT 1 FROM dim_customer d WHERE d.customer_key=s.customer_key);")
ADD="ALTER TABLE fact_sales ADD FOREIGN KEY (date_key) REFERENCES dim_date, ADD FOREIGN KEY (store_key) REFERENCES dim_store, ADD FOREIGN KEY (product_key) REFERENCES dim_product, ADD FOREIGN KEY (customer_key) REFERENCES dim_customer;"
cells=[(v,r) for v in VERS for r in range(3)]
random.seed(41203); random.shuffle(cells)
out=open(f"{B}/logs/runs_pattern.jsonl","a")
for v,r in cells:
    use(v)
    o=psql(v,"\\timing on\n"+ORPHAN+"\n\\timing off\n")
    orphan_ms=float(re.findall(r"Time: ([\d.]+) ms",o)[-1]); orph=int(re.findall(r"ORPH=(\d+)",o)[-1])
    psql(v,f"DROP TABLE IF EXISTS fact_sales; CREATE TABLE fact_sales({COLS}, {FKS}); CHECKPOINT;")
    o=psql(v,"\\timing on\n"+LOAD["copy"]+"\n\\timing off\n")
    ne_ms=float(re.findall(r"Time: ([\d.]+) ms",o)[-1])
    psql(v,f"DROP TABLE IF EXISTS fact_sales; CREATE TABLE fact_sales({COLS}); "+LOAD["copy"]+LOAD["copy"]+"CHECKPOINT;")
    o=psql(v,"\\timing on\n"+ADD+"\n\\timing off\nSELECT 'ROWS='||count(*) FROM fact_sales;")
    add10_ms=float(re.findall(r"Time: ([\d.]+) ms",o)[-1]); n=int(re.findall(r'ROWS=(\d+)',o)[-1])
    rec=dict(ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"),version=v,rep=r,orphan_check_ms=orphan_ms,orphans=orph,copy_not_enforced_ms=ne_ms,add_fk_on_10m_ms=add10_ms,fact_rows=n)
    print(json.dumps(rec),flush=True); out.write(json.dumps(rec)+"\n"); out.flush()
if cur: pgctl(cur,"stop")
