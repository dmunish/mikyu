"""Truncation check: how much do shorter measure windows move the Phase 0 readings?

Usage: python trunc.py <campaign>
Only per-second rows exist on disk (no raw samples), so a window's p99 is the
sample-weighted mean of that window's per-second p99s (calibrated in cal.py: median 0.97x the true run p99); that
estimator is first validated against the run's true p99 over the full window.
"""
import glob, json, os, sys
import numpy as np
import pandas as pd

ROOT = sys.argv[1]
WARM = 5
WINDOWS = {"20s": 20, "30s": 30, "45s": 45, "60s": 60}
SLO = 12e6  # ns, the Phase 0 feasibility line


def est(df, total):
    d = df[(df.t > WARM) & (df.t <= total)]
    d = d[d.produce_samples > 0]
    n = d.produce_samples.values.astype(float)
    return dict(
        p99=np.average(d.produce_p99_ns.values, weights=n) / 1e6,
        p99med=np.median(d.produce_p99_ns.values) / 1e6,
        p50=np.average(d.produce_p50_ns.values, weights=n) / 1e6,
        rate=d.produce_msgs_per_sec.mean(),
        commits=d.wal_commits_per_sec.mean(),
        cpu=d.broker_cpu_cores.mean(),
        offered=d.offered_msgs_per_sec.mean(),
    )


rows = []
man = json.load(open(ROOT + "/manifest.json"))["runs"]
for r in man:
    res = glob.glob(f"{ROOT}/{r['id']}/bench/*/result.json")
    if not res:
        continue
    R = json.load(open(res[0]))
    if not R.get("complete"):
        continue
    s = pd.read_csv(os.path.dirname(res[0]) + "/series.csv")
    s = s[s.phase == "measure"]
    if s.t.max() < 55 or not (r["id"].startswith("0c") or r["id"].startswith("0b")):
        continue
    o = dict(id=r["id"], true_p99=R["metrics"]["producers"]["latency"]["p99_ns"] / 1e6)
    for k, tot in WINDOWS.items():
        for m, v in est(s, tot).items():
            o[f"{m}_{k}"] = v
    rows.append(o)
df = pd.DataFrame(rows)
df["kind"] = df.id.str[:2]
print(f"runs: {len(df)}  (0b {sum(df.kind=='0b')}, 0c {sum(df.kind=='0c')})\n")

# 1. estimator validity at 60 s against the true run p99
ok = df[df.true_p99 < 1000]
print("1. estimator vs true run p99 (runs with p99 < 1 s)")
print("   median ratio est60/true: %.2f  p5-p95: %.2f-%.2f"
      % ((ok.p99_60s / ok.true_p99).median(), (ok.p99_60s / ok.true_p99).quantile(.05), (ok.p99_60s / ok.true_p99).quantile(.95)))

# 2. window vs full-window estimate, per metric (ratio spread)
print("\n2. truncated / 60 s ratio, healthy runs (60 s p99 < 100 ms): median, p5, p95")
h = df[df.p99_60s < 100]
for m in ["p99", "p50", "commits", "cpu", "rate"]:
    for k in ["20s", "30s", "45s"]:
        x = h[f"{m}_{k}"] / h[f"{m}_60s"]
        print(f"   {m:8s}{k}: {x.median():.3f}  {x.quantile(.05):.3f}  {x.quantile(.95):.3f}")

# 3. 0b: repeat noise at each window
b = df[df.id.str.startswith("0b-S")]
print(f"\n3. 0b static arm (n={len(b)}): run-to-run sd of p99 and CV")
for k in WINDOWS:
    v = b[f"p99_{k}"]
    print(f"   {k}: mean {v.mean():.2f} ms  sd {v.std():.2f}  cv {v.std()/v.mean():.3f}")

# 4. 0c: do conclusions survive?
c = df[df.kind == "0c"].copy()
c["load"] = c.id.str.extract(r"-l(\d+)-")[0]
c["cell"] = c.id.str.replace(r"-r\d+$", "", regex=True)
print(f"\n4. 0c cells (n={len(c)}): feasibility (p99 <= 12 ms and delivered >= 95%) agreement")
for k in ["20s", "30s", "45s"]:
    f60 = (c.p99_60s * 1e6 <= SLO) & (c.rate_60s >= .95 * c.offered_60s)
    fk = (c[f"p99_{k}"] * 1e6 <= SLO) & (c[f"rate_{k}"] >= .95 * c[f"offered_{k}"])
    print(f"   {k}: disagree on {int((f60 != fk).sum())}/{len(c)} cells")
    for i in c.index[f60 != fk]:
        print(f"      {c.id[i]}: 60s p99 {c.p99_60s[i]:.1f} -> {k} {c['p99_' + k][i]:.1f}")

print("\n   cheapest feasible cell per load (fewest commits/s), by window")
for ld, g in c.groupby("load"):
    out = []
    for k in ["60s", "30s", "20s"]:
        f = g[(g[f"p99_{k}"] * 1e6 <= SLO) & (g[f"rate_{k}"] >= .95 * g[f"offered_{k}"])]
        out.append(k + ": " + (f.loc[f[f"commits_{k}"].idxmin(), "cell"][3:] + f" ({f[f'commits_{k}'].min():.0f}/s)" if len(f) else "none"))
    print(f"   load {ld}: " + " | ".join(out))

# 5. cliff cells: caught at short windows?
cl = c[(c.p99_60s > 100) | (c.rate_60s < .9 * c.offered_60s)]
print(f"\n5. cliff cells at 60 s: {len(cl)}; flagged at 20 s: "
      f"{int(((cl.p99_20s > 100) | (cl.rate_20s < .9 * cl.offered_20s)).sum())}")
nc = c.drop(cl.index)
print(f"   false cliffs at 20 s among {len(nc)} healthy cells: "
      f"{int(((nc.p99_20s > 100) | (nc.rate_20s < .9 * nc.offered_20s)).sum())}")

# 6. cell-to-cell rank agreement of p99 and commits among healthy cells
hc = c.drop(cl.index)

for m in ["p99", "commits"]:
    print(f"\n6. rank correlation of {m} across healthy cells, 60 s vs window: " +
          ", ".join(f"{k} {hc[m+'_60s'].rank().corr(hc[m+'_'+k].rank()):.3f}" for k in ['20s', '30s', '45s']))
