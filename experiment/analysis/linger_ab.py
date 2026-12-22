"""Fixed vs adaptive linger, cell by cell. Usage: python linger_ab.py <runs dir holding linger-fixed and linger-adaptive>"""
import sys,re,json,glob,csv,os,statistics as st
AB=sys.argv[1]
def load(c):
    m=json.load(open(f"{AB}/{c}/manifest.json")); out={}
    for r in m["runs"]:
        d=f"{AB}/{c}/{r['id']}"; res=glob.glob(d+"/bench/*/result.json")
        if not res: continue
        R=json.load(open(res[0]))
        if not R.get("complete"): continue
        rows=[x for x in csv.DictReader(open(os.path.dirname(res[0])+"/series.csv")) if x["phase"]=="measure"]
        cm=[float(x["wal_commits_per_sec"]) for x in rows if x.get("wal_commits_per_sec")]
        P=R["metrics"]["producers"]; L=P["latency"]
        w=r["max_flush_wait"]; x=float(re.match(r"[0-9.]+",w).group()); wv=x/1000 if "s" in w and not w.endswith("ms") else x
        out[(r["load"],wv,r["max_flush_bytes"]//1024)]=dict(p50=L["p50_ns"]/1e6,p99=L["p99_ns"]/1e6,cm=st.mean(cm),ok=P["throughput_msgs_per_sec"]/r["rate"],cpu=R["metrics"]["resources"]["broker"]["cpu_cores_mean"],rec=st.mean([float(x["wal_commit_records"]) for x in rows if x.get("wal_commit_records")]))
    return out
F=load("linger-fixed"); A=load("linger-adaptive")
print(f"{'load':>4} {'wait':>5} {'KiB':>5} | {'p50 fix':>7} {'p50 ada':>7} | {'p99 fix':>7} {'p99 ada':>7} | {'cmt/s fix':>9} {'cmt/s ada':>9} | {'deliv fix':>9} {'deliv ada':>9} | {'cpu f':>5} {'cpu a':>5}")
for k in sorted(F):
    if k not in A: continue
    f,a=F[k],A[k]
    print(f"{k[0]:>4} {k[1]:>5g} {k[2]:>5} | {f['p50']:7.2f} {a['p50']:7.2f} | {f['p99']:7.1f} {a['p99']:7.1f} | {f['cm']:9.0f} {a['cm']:9.0f} | {f['ok']:9.3f} {a['ok']:9.3f} | {f['cpu']:5.2f} {a['cpu']:5.2f}")
