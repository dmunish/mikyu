"""Design checks on Phase 0 data: signal visibility, jitter power, trigger replay. Usage: review.py <runs/p0> [linger-fixed]"""
import glob, json, os, sys
import numpy as np, pandas as pd
ROOT = sys.argv[1]
def load(root, pre):
    for d in sorted(glob.glob(f"{root}/{pre}*")):
        f = glob.glob(d + "/bench/*/result.json")
        if not f: continue
        R = json.load(open(f[0]))
        if not R.get("complete"): continue
        s = pd.read_csv(os.path.dirname(f[0]) + "/series.csv")
        yield os.path.basename(d), R, s[(s.phase == "measure") & (s.t > 5)], d
print("A. corrected latency vs service time (ms), 0c")
for i, R, s, _ in load(ROOT, "0c"):
    P = R["metrics"]["producers"]
    if "w50ms" in i or ("w10ms" in i and ("b64K" in i or "b4096K" in i)):
        print(f"  {i:30s} corrected p99 {P['latency']['p99_ns']/1e6:9.1f}  service p99 {P['service']['p99_ns']/1e6:7.1f}  delivered {s.produce_msgs_per_sec.mean()/s.offered_msgs_per_sec.mean():.2f}  commits {s.wal_commits_per_sec.mean():.0f}")
print("\nB. jitter metrics on 0b-S: mean, CV, and min detectable change (80% power, 2-sided 5%, normal approx)")
def J(s):
    p = s.produce_p99_ns.values/1e6; m = s.produce_p50_ns.values/1e6
    return dict(sd_p99=p.std(ddof=1), var_p99=p.var(ddof=1), mad_p99=np.median(abs(p-np.median(p))), iqr_p99=np.subtract(*np.percentile(p,[75,25])),
                absdiff_p50=abs(np.diff(m)).mean(), absdiff_p99=abs(np.diff(p)).mean(), sd_logp99=np.log(p).std(ddof=1))
j = pd.DataFrame([J(s) for _,_,s,_ in load(ROOT,"0b-S")])
for c in j:
    cv = j[c].std()/j[c].mean()
    print(f"  {c:12s} mean {j[c].mean():7.3f} cv {cv:.2f}  MDE n=5 {2.8*cv*np.sqrt(2/5)*100:4.0f}%  n=10 {2.8*cv*np.sqrt(2/10)*100:4.0f}%  reps for 20%: {2*(2.8*cv/.2)**2:.0f}")
print("\nC. trigger replay on 0b-N tuner.csv (steady, nothing to react to)")
def trig(p, delta, k, med, iv=2):
    fires = viol = run = 0; n = 0
    for t in range(3, len(p)):
        fl = p[max(0,t-30):t].min(); sig = np.median(p[t-2:t+1]) if med else p[t]
        n += 1; v = sig > fl*(1+delta); viol += v; run = run+1 if v else 0
        if run == k: fires += 1; run = 0
    return fires, viol, n
runs = []
for i,_,_,d in load(ROOT,"0b-N"):
    t = pd.read_csv(d+"/tuner.csv"); t = t[t.p99_ns > 0]; runs.append(t.p99_ns.values[2:]/1e6)
print("  signal p99 per run (median):", [round(float(np.median(r)),2) for r in runs], "intervals", [len(r) for r in runs])
for name,dl,k,med in [("noise 26% k=3 median3",.26,3,1),("noise 26% k=1 raw",.26,1,0),("40% k=1 raw",.4,1,0),("40% k=1 median3",.4,1,1),("40% k=3 median3",.4,3,1)]:
    r = [trig(p,dl,k,med) for p in runs]; print(f"  {name:24s} false fires per 4 min: {sum(x[0] for x in r)/sum(x[2] for x in r)*120:5.1f}   violating intervals {sum(x[1] for x in r)/sum(x[2] for x in r):.0%}")
print("\nD. default (10ms/4MiB) p99/service by load; and fixed-linger cells on the later host")
for i,R,s,_ in load(ROOT,"0c"):
    if "w10ms-b4096K" in i: P=R["metrics"]["producers"]; print(f"  {i}: corrected {P['latency']['p99_ns']/1e6:.1f} service {P['service']['p99_ns']/1e6:.1f}")
if len(sys.argv)>2:
    for i,R,s,_ in load(sys.argv[2],"0c"):
        P=R["metrics"]["producers"]; print(f"  AB {i}: corrected {P['latency']['p99_ns']/1e6:.1f} service {P['service']['p99_ns']/1e6:.1f}")
