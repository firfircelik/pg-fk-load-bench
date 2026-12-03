import subprocess, random, re, json, time, sys, os
B="/workspace/linkedin/bench-2026-12-03"; D="/tmp/b1203"
VERS={"18.7":54187,"19.0":54190}
COLS="sale_id bigint, date_key int, store_key int, product_key int, customer_key bigint, qty int, amount numeric(12,2)"
def ddl(variant):
    if variant=="nofk": fk=""
    else:
        cust = "dim_customer_p" if variant=="fk_partref" else "dim_customer"
        fk=(", FOREIGN KEY (date_key) REFERENCES dim_date, FOREIGN KEY (store_key) REFERENCES dim_store,"
            " FOREIGN KEY (product_key) REFERENCES dim_product, FOREIGN KEY (customer_key) REFERENCES "+cust)
    return f"DROP TABLE IF EXISTS fact_sales; CREATE TABLE fact_sales({COLS}{fk});"
LOAD={"copy":"COPY fact_sales FROM '/tmp/b1203/data/sales.csv' WITH (FORMAT csv);",
      "insert_select":"INSERT INTO fact_sales SELECT * FROM stage_sales;"}
cur=None
def pgctl(v,a):
    subprocess.run([f"{B}/pg-{v}/bin/pg_ctl","-D",f"{D}/data-{v}","-l",f"{B}/logs/server-{v}.log","-w",a],check=True,capture_output=True)
def psql(v,sql):
    r=subprocess.run([f"{B}/pg-{v}/bin/psql","-X","-v","ON_ERROR_STOP=1","-p",str(VERS[v]),"-h","/tmp","-d","bench","-q"],input=sql,text=True,capture_output=True)
    if r.returncode: raise SystemExit(r.stderr)
    return r.stdout
def use(v):
    global cur
    if cur==v: return
    if cur: pgctl(cur,"stop")
    pgctl(v,"start"); cur=v
    psql(v,"SELECT pg_prewarm(c) FROM unnest(array['dim_date','dim_store','dim_product','dim_customer','dim_customer_p_0','dim_customer_p_1','dim_customer_p_2','dim_customer_p_3','dim_customer_p_4','dim_customer_p_5','dim_customer_p_6','dim_customer_p_7','dim_date_pkey','dim_store_pkey','dim_product_pkey','dim_customer_pkey','stage_sales']) c;"
         "SELECT pg_prewarm(indexrelid::regclass::text) FROM pg_index WHERE indrelid::regclass::text LIKE 'dim_customer_p_%';")
reps=int(sys.argv[1]) if len(sys.argv)>1 else 3
variants=sys.argv[2].split(",") if len(sys.argv)>2 else ["nofk","fk","fk_partref"]
loads=sys.argv[3].split(",") if len(sys.argv)>3 else ["copy","insert_select"]
cells=[(v,var,l,r) for v in VERS for var in variants for l in loads for r in range(reps)]
random.seed(20261203); random.shuffle(cells)
out=open(f"{B}/logs/runs.jsonl","a")
for v,var,l,r in cells:
    use(v)
    psql(v, ddl(var)+"CHECKPOINT;")
    o=psql(v,"\\timing on\n"+LOAD[l]+"\n\\timing off\nSELECT 'ROWS='||count(*) FROM fact_sales;")
    ms=float(re.findall(r"Time: ([\d.]+) ms",o)[-1]); n=int(re.findall(r'ROWS=(\d+)',o)[-1])
    rec=dict(ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"),version=v,variant=var,load=l,rep=r,ms=ms,rows=n)
    print(json.dumps(rec),flush=True); out.write(json.dumps(rec)+"\n"); out.flush()
if cur: pgctl(cur,"stop")
