"""Offline trigger and objective calibration on the client signal. Usage: trigger.py <runs/p0> [linger-fixed]"""
import glob, json, os, sys
import numpy as np, pandas as pd
ROOT = sys.argv[1]
def load(root, pre):
    for d in sorted(glob.glob(f"{root}/{pre}*")):
        f = glob.glob(d + "/bench/*/result.json")
        if not f: continue
        R = json.load(open(f[0]))
        if not R.get("complete"): continue
        s = pd.read_csv(os.path.dirname(f[0]) + "/series.csv"); s = s[s.phase == "measure"].reset_index(drop=True)
        yield os.path.basename(d), R, s
def sig(s):  # one reading per 2 s interval: sample-weighted mean of its per-second corrected p99s
    s = s.iloc[4:len(s)//2*2]; g = np.arange(len(s))//2; w = s.produce_samples.fillna(0).values; p = s.produce_p99_ns.fillna(0).values/1e6
    return np.bincount(g, p*w)/np.maximum(np.bincount(g, w), 1), s.t.values[1::2]
def fires(p, band, k, med, base, warm=5, W=30):
    out=[]; run=0
    for t in range(warm, len(p)):
        h=p[max(0,t-W):t]; b=np.median(h) if base=="median" else h.min()
        x=np.median(p[t-2:t+1]) if med else p[t]
        run = run+1 if x > b*(1+band) else 0
        if run==k: out.append(t); run=0
    return out
st=[sig(s)[0] for _,_,s in load(ROOT,"0b-")]
n=sum(len(p)-5 for p in st); print(f"steady: {len(st)} runs, {n} intervals = {n*2/60:.0f} min")
dev=np.concatenate([p/np.median(p)-1 for p in st]); print("one-sided deviation from run median p90/p95/p99:", np.round(np.percentile(dev,[90,95,99]),2))
med3=np.concatenate([[np.median(p[i-2:i+1])/np.median(p)-1 for i in range(2,len(p))] for p in st]); print("same, median-of-3:", np.round(np.percentile(med3,[90,95,99]),2))
late=[(i,sig(s)) for i,_,s in load(ROOT,"0d-l090") if "to-20ms_4096K" in i]
print("detection set:", len(late), "switches into the 20ms/4MiB cliff at 0.9C (switch at 30 s)")
for name,b,k,m,base in [("floor 26% k3 med",.26,3,1,"min"),("floor 40% k1",.4,1,0,"min"),("median 40% k1",.4,1,0,"median")]+[(f"median {int(b*100)}% k{k} med",b,k,1,"median") for b in (.1,.15,.2,.25,.3) for k in (1,2,3)]:
    f=sum(len(fires(p,b,k,m,base)) for p in st)/n*120
    lag=[]; 
    for i,(p,t) in late:
        a=[t[j]-30 for j in fires(p,b,k,m,base) if t[j]>30]; lag.append(a[0] if a else np.nan)
    print(f"  {name:20s} false fires/4min {f:5.1f}  detected {np.isfinite(lag).sum()}/{len(lag)}  median lag {np.nanmedian(lag):.0f} s")
print("\nobjective = factor x S's median p99 at 0.5C")
def cells(root): 
    r=[]
    for i,R,s in load(root,"0c"):
        x=i.split("-"); r.append(dict(load=x[1],cell="-".join(x[2:4]),p99=R["metrics"]["producers"]["latency"]["p99_ns"]/1e6,dlv=s.produce_msgs_per_sec.mean()/s.offered_msgs_per_sec.mean(),c=s.wal_commits_per_sec.mean()))
    return pd.DataFrame(r)
ref=np.median([R["metrics"]["producers"]["latency"]["p99_ns"]/1e6 for _,R,_ in load(ROOT,"0b-S")])
sets=[("phase0",cells(ROOT),ref)]
if len(sys.argv)>2:
    a=cells(sys.argv[2]); sets.append(("later host",a,a[(a.load=="l050")&(a.cell=="w10ms-b4096K")].p99.iloc[0]))
for nm,c,r in sets:
    for f in (1.1,1.25,1.5):
        print(f" {nm} ref {r:.1f} x{f} = {r*f:.1f} ms:", end=" ")
        for l,g in c.groupby("load"):
            ok=g[(g.p99<=r*f)&(g.dlv>=.95)]; S=g[g.cell=="w10ms-b4096K"].iloc[0]
            print(f"{l}: {len(ok)}/{len(g)} feasible, best {ok.loc[ok.c.idxmin()].cell if len(ok) else '-'} ({ok.c.min():.0f}/s), S {'ok' if S.p99<=r*f else 'VIOLATES'} {S.p99:.1f};",end=" ")
        print()
