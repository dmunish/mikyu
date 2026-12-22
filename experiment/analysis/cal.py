"""Which per-window p99 estimator tracks a run's true p99? Usage: python cal.py <campaign>"""
import glob,json,os,sys,numpy as np,pandas as pd
ROOT=sys.argv[1];out=[]
for r in json.load(open(ROOT+"/manifest.json"))["runs"]:
    res=glob.glob(f"{ROOT}/{r['id']}/bench/*/result.json")
    if not res: continue
    R=json.load(open(res[0]))
    if not R.get("complete"): continue
    s=pd.read_csv(os.path.dirname(res[0])+"/series.csv");s=s[(s.phase=="measure")&(s.t>0)&(s.produce_samples>0)]
    t=R["metrics"]["producers"]["latency"]["p99_ns"]/1e6
    if t>1000: continue
    p=s.produce_p99_ns.values/1e6;n=s.produce_samples.values.astype(float)
    out.append(dict(true=t,wmean=np.average(p,weights=n),med=np.median(p),wq99=np.sort(p)[int(.99*(len(p)-1))],wmax=p.max(),
      p90=np.quantile(p,.9),mx=R["metrics"]["producers"]["latency"]["max_ns"]/1e6))
d=pd.DataFrame(out)
for c in ["wmean","med","p90","wmax"]:
    x=d[c]/d.true;print(c,"median ratio %.2f  p5 %.2f p95 %.2f"%(x.median(),x.quantile(.05),x.quantile(.95)))
