"""0d: excess p99, peak and settling time of each configuration switch. Usage: python atlas.py <campaign>"""
import re
from load import *
m,runs=load(); D=[r for r in runs if r["m"]["stage"]=="0d"]
BAND=0.26   # 0b: p95 of within-run 2 s-window deviation
def series(r):
    rows=[x for x in r["rows"] if x["phase"]=="measure"]
    return [(float(x["t"]),num(x["produce_p99_ns"])/1e6) for x in rows if num(x["produce_p99_ns"]) is not None]
groups={}
for r in D:
    k=(r["m"]["load"],r["m"]["arm"],r["m"]["from"],r["m"]["to"]); groups.setdefault(k,[]).append(r)
def analyze(r):
    s=series(r); sw=[e for e in r["R"].get("events",[])]; t0=float(r["m"]["switch_at"].rstrip("s")) 
    ev=sw[0]["t"] if sw else t0
    a=[p for t,p in s if t0-15<=t<t0]; b=[p for t,p in s if t>=t0+15]
    sa,sb=st.median(a),st.median(b)
    post=[(t,p) for t,p in s if t>=ev]
    trans=[p for t,p in post if t<ev+10]; excess=st.mean(trans)-sb
    settle=None
    for i,(t,p) in enumerate(post):
        if all(abs(q-sb)<=BAND*sb or q<sb for _,q in post[i:]): settle=t-ev; break
    return dict(sa=sa,sb=sb,excess=excess,peak=max(p for t,p in post if t<ev+10),settle=settle,took=(sw[0].get("took_ns",0)/1e6 if sw else None),err=sw[0].get("error") if sw else None)
rows=[]
for k,rs in sorted(groups.items()):
    A=[analyze(r) for r in rs]
    rows.append((k,A))
print(f"{'load':>4} {'arm':<12} {'a -> b':<36} {'steady a':>8} {'steady b':>8} {'excess10s':>9} {'peak10s':>8} {'settle s':>8} {'update ms':>9}")
for (l,arm,fr,to),A in rows:
    f=lambda key:[x[key] for x in A if x[key] is not None]
    se=f("settle")
    print(f"{l:>4} {arm:<12} {fr+' -> '+to:<36} {st.median(f('sa')):8.1f} {st.median(f('sb')):8.1f} {st.median(f('excess')):+9.2f} {st.median(f('peak')):8.1f} {('%.0f'%st.median(se)) if se else 'n/a':>8} {st.median(f('took')):9.1f}")
errs=[(r["m"]["id"],e["error"]) for r in D for e in r["R"].get("events",[]) if e.get("error")]
print("\nswitch errors:",errs[:5],len(errs))
