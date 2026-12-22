"""0c: the landscape per load, then the cheapest feasible setting per load. Usage: python landscape.py <campaign>"""
from load import *
m,runs=load(); C=[r for r in runs if r["m"]["stage"]=="0c"]
def wv(r):
    import re; s=r["m"]["max_flush_wait"]; x=float(re.match(r"[0-9.]+",s).group()); return x/1000 if "s" in s and not s.endswith("ms") else x
ws=sorted({wv(r) for r in C}); bs=sorted({r["m"]["max_flush_bytes"] for r in C}); loads=sorted({r["m"]["load"] for r in C})
print("waits(ms)",ws,"bytes(KiB)",[b//1024 for b in bs],"loads",loads,"n",len(C),"reps",sorted({r["m"]["rep"] for r in C}))
def cell(l,w,b,f):
    v=[f(r) for r in C if r["m"]["load"]==l and wv(r)==w and r["m"]["max_flush_bytes"]==b]; return st.mean(v) if v else None
for l in loads:
    rate=[r for r in C if r["m"]["load"]==l][0]["m"]["rate"]
    for name,f,fmt in (("run p99 ms",lambda r:r["P"]["latency"]["p99_ns"]/1e6,"{:7.2f}"),("p50 ms",lambda r:r["P"]["latency"]["p50_ns"]/1e6,"{:7.2f}"),("commits/s",lambda r:st.mean(col(r["rows"],"wal_commits_per_sec")),"{:7.0f}"),("delivered/offered",lambda r:r["P"]["throughput_msgs_per_sec"]/r["m"]["rate"],"{:7.3f}"),("cpu cores",lambda r:r["res"]["cpu_cores_mean"],"{:7.2f}")):
        print(f"\nload {l} ({rate} msg/s)  {name}   rows=wait(ms), cols=bytes KiB {[b//1024 for b in bs]}")
        for w in ws:
            print(f"{w:6g} "+" ".join((fmt.format(cell(l,w,b,f)) if cell(l,w,b,f) is not None else "     - ") for b in bs))

# go/no-go: does the cheapest feasible setting change with load?
def rec(r): return dict(w=wv(r),b=r["m"]["max_flush_bytes"]//1024,l=r["m"]["load"],p99=r["P"]["latency"]["p99_ns"]/1e6,cm=st.mean(col(r["rows"],"wal_commits_per_sec")),ok=r["P"]["throughput_msgs_per_sec"]/r["m"]["rate"]>0.98)
T=[rec(r) for r in C]
for L in (10.5,11,12,13,15):
    print(f"\nobjective p99 <= {L} ms: cheapest (fewest commits/s) feasible cell at each load")
    best={}
    for l in (0.25,0.5,0.9):
        F=[t for t in T if t["l"]==l and t["p99"]<=L and t["ok"]]
        if not F: print(f"  load {l}: none feasible"); continue
        b=min(F,key=lambda t:t["cm"]); best[l]=b
        second=sorted(F,key=lambda t:t["cm"])[:3]
        print(f"  load {l}: wait {b['w']:g} ms, bytes {b['b']} KiB  p99 {b['p99']:.1f}  commits/s {b['cm']:.0f}   (feasible cells {len(F)}/16; next: "+"; ".join(f"{t['w']:g}ms/{t['b']}K {t['cm']:.0f}" for t in second[1:])+")")
    print("  same point at every load:",len({(b['w'],b['b']) for b in best.values()})==1)
# what does the S default cost vs the best, per load (objective 12)?
print("\ndefault (10ms,4096K) vs best at objective 12 ms")
for l in (0.25,0.5,0.9):
    d=[t for t in T if t["l"]==l and t["w"]==10 and t["b"]==4096][0]; F=[t for t in T if t["l"]==l and t["p99"]<=12 and t["ok"]]; b=min(F,key=lambda t:t["cm"])
    print(f" load {l}: default p99 {d['p99']:.1f} ms, {d['cm']:.0f} commits/s ; best {b['w']:g}ms/{b['b']}K p99 {b['p99']:.1f} {b['cm']:.0f} commits/s")
# how much of the grid is dangerous
bad=[t for t in T if not t["ok"] or t["p99"]>30]
print("\ncells with collapse (delivered<98% or p99>30ms):",[(t['l'],t['w'],t['b'],round(t['p99'])) for t in bad])
# p99 floor: min p99 per load
for l in (0.25,0.5,0.9): print(f"load {l}: min p99 {min(t['p99'] for t in T if t['l']==l):.2f} ms; cells within 15% of min: {sum(1 for t in T if t['l']==l and t['p99']<=1.15*min(u['p99'] for u in T if u['l']==l))}/16")
