# Rerun only 18.7 cust_only_partref COPY (the cell with the 117s outlier).
# Same protocol as bench_single.py: prewarm on start, CHECKPOINT, COPY, count.
import subprocess, re, json, time, sys, os
sys.path  # keep
B="/workspace/linkedin/bench-2026-12-03"; D="/tmp/b1203"
VERS={"18.7":54187}
COLS="sale_id bigint, date_key int, store_key int, product_key int, customer_key bigint, qty int, amount numeric(12,2)"
LOAD_COPY="COPY fact_sales FROM '/tmp/b1203/data/sales.csv' WITH (FORMAT csv);"

def pgctl(v,a):
    subprocess.run([f"{B}/pg-{v}/bin/pg_ctl","-D",f"{D}/data-{v}","-l",f"{B}/logs/server-{v}.log","-w",a],check=True,capture_output=True)
def psql(v,sql):
    r=subprocess.run([f"{B}/pg-{v}/bin/psql","-X","-v","ON_ERROR_STOP=1","-p",str(VERS[v]),"-h","/tmp","-d","bench","-q"],input=sql,text=True,capture_output=True)
    if r.returncode: raise SystemExit(r.stderr)
    return r.stdout

v="18.7"
pgctl(v,"start")
psql(v,"SELECT pg_prewarm(c) FROM unnest(array['dim_date','dim_store','dim_product','dim_customer','dim_customer_p_0','dim_customer_p_1','dim_customer_p_2','dim_customer_p_3','dim_customer_p_4','dim_customer_p_5','dim_customer_p_6','dim_customer_p_7','dim_date_pkey','dim_store_pkey','dim_product_pkey','dim_customer_pkey','stage_sales']) c;"
     "SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE 'dim_customer_p_%';")
ddl="DROP TABLE IF EXISTS fact_sales; CREATE TABLE fact_sales("+COLS+", FOREIGN KEY (customer_key) REFERENCES dim_customer_p);"
out=open(f"{B}/logs/runs_single_rerun.jsonl","a")
for r in range(3):
    psql(v, ddl+"CHECKPOINT;")
    o=psql(v,"\\timing on\n"+LOAD_COPY+"\n\\timing off\nSELECT 'ROWS='||count(*) FROM fact_sales;")
    ms=float(re.findall(r"Time: ([\d.]+) ms",o)[-1]); n=int(re.findall(r'ROWS=(\d+)',o)[-1])
    rec=dict(ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"),version=v,variant="cust_only_partref",load="copy",rep=r,ms=ms,rows=n,note="rerun_outlier_cell")
    print(json.dumps(rec),flush=True); out.write(json.dumps(rec)+"\n"); out.flush()
pgctl(v,"stop")
print("RERUN_DONE", flush=True)
