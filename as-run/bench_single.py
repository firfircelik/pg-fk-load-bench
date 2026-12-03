# Only the customer FK: plain vs hash-partitioned referenced table, COPY, both versions.
import subprocess, random, re, json, time, sys
sys.argv=[sys.argv[0]]
exec(open("/workspace/linkedin/bench-2026-12-03/bench.py").read().split("reps=int")[0])
def ddl1(var):
    cust="dim_customer_p" if var=="cust_only_partref" else "dim_customer"
    return f"DROP TABLE IF EXISTS fact_sales; CREATE TABLE fact_sales({COLS}, FOREIGN KEY (customer_key) REFERENCES {cust});"
cells=[(v,var,r) for v in VERS for var in ["cust_only","cust_only_partref"] for r in range(3)]
random.seed(31203); random.shuffle(cells)
out=open(f"{B}/logs/runs_single.jsonl","a")
for v,var,r in cells:
    use(v)
    psql(v, ddl1(var)+"CHECKPOINT;")
    o=psql(v,"\\timing on\n"+LOAD["copy"]+"\n\\timing off\nSELECT 'ROWS='||count(*) FROM fact_sales;")
    ms=float(re.findall(r"Time: ([\d.]+) ms",o)[-1]); n=int(re.findall(r'ROWS=(\d+)',o)[-1])
    rec=dict(ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"),version=v,variant=var,load="copy",rep=r,ms=ms,rows=n)
    print(json.dumps(rec),flush=True); out.write(json.dumps(rec)+"\n"); out.flush()
if cur: pgctl(cur,"stop")
