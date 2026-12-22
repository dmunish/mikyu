"""Commit latency beside client latency for four 0c cells. Usage: python commit.py <campaign>"""
from load import *
m,runs=load()
for pre in ("0c-l050-w500us-b16K","0c-l050-w10ms-b4096K","0c-l025-w500us-b16K","0c-l090-w500us-b16K"):
    r=[x for x in runs if x["m"]["id"].startswith(pre)][0]
    cp=col(r["rows"],"wal_commit_p99_ns"); p99=col(r["rows"],"produce_p99_ns"); svc=col(r["rows"],"produce_service_p99_ns")
    print(pre,"commit p99 (per-sec) median %.1f ms, p95 %.1f; client p99 median %.1f ms; service p99 median %.1f ms"%(st.median(cp)/1e6,pct(cp,.95)/1e6,st.median(p99)/1e6,st.median(svc)/1e6))
