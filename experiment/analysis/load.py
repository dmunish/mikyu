"""Shared loader: reads the completed runs of the campaign directory given as the first argument."""
import csv,glob,json,math,os,sys,statistics as st
ROOT=sys.argv[1] if len(sys.argv)>1 else sys.exit("usage: python <script>.py <campaign dir>, e.g. ../runs/phase0")
def num(x):
    try:
        v=float(x); return v if v==v else None
    except: return None
def load(root=ROOT):
    m=json.load(open(root+"/manifest.json",encoding="utf-8")); out=[]
    for r in m["runs"]:
        d=f"{root}/{r['id']}"; res=glob.glob(d+"/bench/*/result.json")
        if not res: continue
        R=json.load(open(res[0],encoding="utf-8"))
        if not R.get("complete"): continue
        rows=list(csv.DictReader(open(os.path.dirname(res[0])+"/series.csv")))
        tun=[]
        if os.path.exists(d+"/tuner.csv"): tun=list(csv.DictReader(open(d+"/tuner.csv")))
        out.append(dict(dir=d,m=r,R=R,rows=rows,tun=tun,P=R["metrics"]["producers"],res=R["metrics"]["resources"]["broker"]))
    return m,out
def col(rows,k,phase="measure"):
    return [v for x in rows if x["phase"]==phase for v in [num(x.get(k))] if v is not None]
def pct(v,p):
    v=sorted(v); k=(len(v)-1)*p; f=math.floor(k); c=math.ceil(k); return v[f]+(v[c]-v[f])*(k-f)
def cv(v): return st.pstdev(v)/st.mean(v) if len(v)>1 and st.mean(v) else float("nan")
