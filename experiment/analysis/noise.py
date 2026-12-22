"""0b: run-to-run noise, N - S, and the tuner signal's spread (client latency; broker latency in the Phase 0 archive). Usage: python noise.py <campaign>"""
import random
from load import *
m,runs=load(); print("capacity",m["capacity"],"runs loaded",len(runs))
S=[r for r in runs if r["m"]["id"].startswith("0b-S")]; N=[r for r in runs if r["m"]["id"].startswith("0b-N")]
def summ(name,G):
    p99=[r["P"]["latency"]["p99_ns"]/1e6 for r in G]; p50=[r["P"]["latency"]["p50_ns"]/1e6 for r in G]
    thr=[r["P"]["throughput_msgs_per_sec"] for r in G]
    sec=[cv(col(r["rows"],"produce_p99_ns")) for r in G]
    cm=[st.mean(col(r["rows"],"wal_commits_per_sec")) for r in G]; rec=[st.mean(col(r["rows"],"wal_commit_records")) for r in G]
    cpu=[r["res"]["cpu_cores_mean"] for r in G]
    print(f"\n{name} n={len(G)}")
    print(f" run p50 ms: mean {st.mean(p50):.2f}  run p99 ms: mean {st.mean(p99):.2f} sd {st.stdev(p99):.2f} CV {cv(p99):.3f} range {min(p99):.2f}-{max(p99):.2f}")
    print(f" delivered {st.mean(thr):.0f} msg/s; commits/s {st.mean(cm):.0f}; rec/commit {st.mean(rec):.1f}; cpu {st.mean(cpu):.2f}")
    print(f" within-run CV of per-second p99: median {st.median(sec):.3f} (range {min(sec):.3f}-{max(sec):.3f})")
    return p99
a=summ("S static",S); b=summ("N null tuner",N)
d=st.mean(b)-st.mean(a); random.seed(1); allv=a+b; c=0
for _ in range(20000):
    random.shuffle(allv); c+= abs(st.mean(allv[:len(b)])-st.mean(allv[len(b):]))>=abs(d)
print(f"\nN-S run p99 diff {d:+.3f} ms ({d/st.mean(a)*100:+.1f}%), permutation p={c/20000:.3f}")
# tuner signal: 2s-window p99 in N runs
dev=[]; allw=[]
for r in N:
    w=[num(x["signal_p99_ns"]) for x in r["tun"]]; w=[v/1e6 for v in w if v]
    if len(w)<5: continue
    med=st.median(w); allw+=w; dev+=[abs(v-med)/med for v in w]
print(f"\ntuner 2s-window p99 (N runs, {len(allw)} windows): median {st.median(allw):.2f} ms, p5 {pct(allw,.05):.2f}, p95 {pct(allw,.95):.2f}, p99 {pct(allw,.99):.2f}, max {max(allw):.2f}")
print(f" within-run 2s-window deviation from the run median: p95 {pct(dev,.95):.3f}, p99 {pct(dev,.99):.3f}  (trigger band candidate, FrameMQ rule is 0.40)")
frac40=sum(1 for v in dev if v>=0.40)/len(dev); print(f" windows deviating >=40%: {frac40*100:.1f}%")
# reps needed to detect 20% change in run-level p99 (two-sample, alpha .05, power .8)
sd=st.stdev(a); mu=st.mean(a); delta=0.2*mu
n=2*((1.96+0.84)*sd/delta)**2; print(f"\nreps per arm to detect a 20% change in run p99: {n:.1f} (sd {sd:.2f} ms, mean {mu:.2f} ms)")
sec=[cv(col(r["rows"],"produce_p99_ns")) for r in S]; sdj=[st.pstdev(col(r["rows"],"produce_p99_ns"))/1e6 for r in S]
print("within-run jitter sd of per-second p99 (ms), S runs: mean",round(st.mean(sdj),2)," sd across runs",round(st.stdev(sdj),2))
