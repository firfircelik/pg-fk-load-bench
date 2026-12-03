# Load without FKs via COPY, then add the 4 FKs in one ALTER (set-based validation). Times both steps.
import subprocess, random, re, json, time, sys
sys.argv=[sys.argv[0]]
exec(open("/workspace/linkedin/bench-2026-12-03/bench.py").read().split("reps=int")[0])
reps=3
cells=[(v,var,r) for v in VERS for var in ["fk","fk_partref"] for r in range(reps)]
random.seed(1203); random.shuffle(cells)
out=open(f"{B}/logs/runs_validate.jsonl","a")
for v,var,r in cells:
    use(v)
    cust="dim_customer_p" if var=="fk_partref" else "dim_customer"
    psql(v, ddl("nofk")+"CHECKPOINT;")
    o=psql(v,"\\timing on\n"+LOAD["copy"]+"\nALTER TABLE fact_sales ADD FOREIGN KEY (date_key) REFERENCES dim_date, ADD FOREIGN KEY (store_key) REFERENCES dim_store, ADD FOREIGN KEY (product_key) REFERENCES dim_product, ADD FOREIGN KEY (customer_key) REFERENCES "+cust+";\n\\timing off\nSELECT 'FKS='||count(*) FROM pg_constraint WHERE conrelid='fact_sales'::regclass AND contype='f' AND convalidated;")
    t=[float(x) for x in re.findall(r"Time: ([\d.]+) ms",o)]
    rec=dict(ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"),version=v,variant=var,load="copy_then_add_fk",rep=r,copy_ms=t[0],add_fk_ms=t[1],ms=t[0]+t[1],validated_fks=int(re.findall(r"FKS=(\d+)",o)[-1]))
    print(json.dumps(rec),flush=True); out.write(json.dumps(rec)+"\n"); out.flush()
if cur: pgctl(cur,"stop")
