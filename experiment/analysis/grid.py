"""The grid's numbers (EXPERIMENT.md §9): run checks, the decomposition with the composite series E, the 2x2 of tuner designs, safety, cost, and the trigger rules.
Usage: python grid.py <grid campaign> [--map <map campaign>] [--csv <file>]"""
import argparse
from datetime import datetime
from load import *
from measure import *

SEED, DRAWS, RESAMPLES = 1, 200, 10000
SPACE = ((0.2e6, 50e6), (16 * 1024, 4096 * 1024))   # wait in ns, bytes (7)
LATE = 0.025       # client backlog, in seconds of load, that marks a second as overloaded
COLLAPSE = 0.99    # a map cell that delivers less than this never settles
ORDER = ["S", "W", "N", "F", "R", "GA", "GC", "RS", "SB", "GT", "LA", "LT"]
NAME = dict(S="default setting", W="10 ms / 64 KiB, held still", GC="always on, PSO in single steps", RS="always on, random search", SB="always on, safe Bayesian", N="observer only", F="GA's best, held still", E="GA's settings, if switching were free", R="GA's moves, no tuner",
            GA="always on, global (PSO)", GT="triggered, global", LA="always on, small steps", LT="triggered, small steps")
METRICS = (("iqr", "IQR of per-second p99"), ("excess", "mean excess over the objective"))

def boot(v):  # median and 95 % bootstrap interval over repetition blocks
    v = np.asarray(v, float)
    if len(v) == 0: return float("nan"), float("nan"), float("nan")
    draws = np.median(np.random.default_rng(SEED).choice(v, (RESAMPLES, len(v))), axis=1)
    return float(np.median(v)), *map(float, np.percentile(draws, [2.5, 97.5]))

def unit(cfg):  # a setting on [0,1]^2 in log space, as the tuners see it
    return np.array([math.log(min(max(v, lo), hi) / lo) / math.log(hi / lo) for v, (lo, hi) in zip(cfg, SPACE)])

class Map:
    """Per-second p99 of every setting held still, at the grid's two loads."""
    def __init__(self, root):
        self.m, runs = load(root); self.cells = {}
        for r in runs:
            if r["m"]["stage"] != "0c": continue
            S = [x for x in r["rows"] if x["phase"] == "measure"]
            p = np.array([ms(x["produce_p99_ns"]) for x in S]); warm = int(secs(r["m"].get("warmup", "5s")))
            got = sum(num(x["produce_msgs_per_sec"]) or 0 for x in S[warm:]); sent = sum(num(x["offered_msgs_per_sec"]) or 0 for x in S[warm:])
            f = r["R"]["spec"]["flush"]; cfg = (secs(f["max_wait"]) * 1e9, f["max_bytes"])
            cell = dict(commits=float(np.mean([num(x["wal_commits_per_sec"]) or 0 for x in S[warm:]])), cfg=cfg, at=unit(cfg), all=p, steady=p[warm:][~np.isnan(p[warm:])], collapses=got < COLLAPSE * sent)
            if len(cell["steady"]): self.cells.setdefault(r["m"]["rate"], []).append(cell)
    def nearest(self, rate, cfg):
        load = min(self.cells, key=lambda k: abs(k - rate)); at = unit(cfg)
        d = [np.linalg.norm(c["at"] - at) for c in self.cells[load]]; i = int(np.argmin(d))
        return self.cells[load][i], d[i]
    def rates_fit(self, rates): return all(min(abs(k - r) for k in self.cells) <= 0.02 * r for r in rates)

def composite(run, M, rng, draws=DRAWS):
    """E as a matrix of draws by seconds, which seconds collapse, and the mean distance to the map. Each disturbed second of run, is redrawn from its setting held still. A setting that cannot carry the load has no steady state: its latency grows from the moment it is applied, so its seconds are matched by age instead, which leaves the backlog it hands on to the switching term."""
    S = run["secs"]; W = run["window"]; first = W[0]["t"]; plan = []; age = 0; far = []
    for prev, x in zip([None] + S, S):
        high = x["sent"] > 1.5 * S[5]["sent"]
        same = prev and prev["cfg"] == x["cfg"] and high == was
        age, was = age + 1 if same else 0, high
        if x["t"] < first or len(plan) == len(W): continue
        cell, d = M.nearest(x["sent"], x["cfg"]); far.append(d)
        plan.append((x, cell, age))
    p = np.stack([np.full(draws, c["all"][min(a, len(c["all"]) - 1)]) if c["collapses"] else rng.choice(c["steady"], draws) for _, c, a in plan], axis=1)
    return p, np.array([c["collapses"] for _, c, _ in plan]), float(np.mean(far))

def late(W):  # seconds that carry or have just drained a client backlog
    owed = [x["owed"] > LATE * max(x["sent"], 1) for x in W]
    return [a or b for a, b in zip(owed, [False] + owed)]

def calm(W): return [x for x, bad in zip(W, late(W)) if not bad]

def score_draws(p, obj):  # the median score over draws, one draw a row
    if not p.shape[1]: return dict(iqr=float("nan"), excess=float("nan"))
    q = np.percentile(p, [75, 25], axis=1)
    return dict(iqr=float(np.median(q[0] - q[1])), excess=float(np.median(np.maximum(p - obj, 0).mean(axis=1))))

def terms(v, blocks):  # the additive decomposition of GA - S, from {arm: per-block values}
    d = lambda a, b: np.array([v[a, i] - v[b, i] for i in blocks]); has = lambda a: all((a, i) in v for i in blocks)
    watch = d("N", "S") if has("N") else None
    out = [("observing (N - S)", watch)] if watch is not None else []
    out.append(("final setting (F - S)", d("F", "S")))
    out += [("trying settings (E - F)", d("E", "F")), ("switching and backlog (R - E)", d("R", "E"))] if has("E") else [("trying and switching (R - F)", d("R", "F"))]
    out.append(("feedback (GA - R - (N - S))", d("GA", "R") - watch) if watch is not None else ("observing and feedback (GA - R)", d("GA", "R")))
    return out + [("total (GA - S)", d("GA", "S"))]

def effects(v, blocks):  # the 2x2 on a log scale: factors by which each design choice multiplies the metric
    L = lambda a: np.array([math.log(max(v[a, i], 1e-3)) for i in blocks])
    ga, gt, la, lt = map(L, ("GA", "GT", "LA", "LT"))
    return [("always on / triggered", (ga + la - gt - lt) / 2), ("global / small steps", (ga + gt - la - lt) / 2), ("interaction", (ga - gt) - (la - lt))]

def tuner_log(r, obj):  # moves, distance, unsafe intervals and own cost, from tuner.csv
    R, m = r["R"], r["m"]; ev = R["events"][0]
    stamp = re.sub(r"(\.\d{6})\d+", r"\1", R["started_at"]).replace("Z", "+00:00")
    zero = datetime.fromisoformat(stamp).timestamp() + ev["t"] - secs(ev["at"]); end = secs(m["duration"])
    T = [t for t in r["tun"] if t["state"] != "error"]
    for t in T: t["t"] = (num(t["wall_ns"]) or 0) / 1e9 - zero
    T = [t for t in T if 0 <= t["t"] <= end]
    if len(T) < 2: return None
    edges = [secs(m["disturb_at"]), secs(m["recover_at"])] if m["condition"] == "step" else []
    moved = [i for i, t in enumerate(T) if t["decision"].startswith("apply:") and not t["update_error"]]
    unsafe, path, cur = 0, np.zeros(2), None
    for i in moved:
        before = T[i - 1] if i else None
        if before and num(before["wait_ns"]): path += abs(unit((num(T[i]["wait_ns"]), num(T[i]["bytes"]))) - unit((num(before["wait_ns"]), num(before["bytes"]))))
        if ms(T[i]["p99_ns"]) <= obj:
            for j in range(i + 1, len(T)):
                if any(T[i]["t"] - 2 <= e <= T[j]["t"] for e in edges) or ms(T[j]["p99_ns"]) <= obj: break
                unsafe += 1
                if j in moved: break
    a, b = T[0], T[-1]; cpu = lambda t: (num(t["cpu_user_s"]) or 0) + (num(t["cpu_sys_s"]) or 0)
    q = lambda k: float(np.median([ms(t[k]) for t in T if num(t[k]) is not None] or [float("nan")]))
    lo, hi = secs(m["disturb_at"]), secs(m["recover_at"]); mid = (lo + hi) / 2
    half = lambda a, b: [num(t["fitness"]) for t in T if a < t["t"] <= b and num(t.get("fitness")) is not None]
    found = [float(np.median(h)) if h else float("nan") for h in (half(lo, mid), half(mid, hi))]
    return dict(found=found, moves=len(moved), wait_path=float(path[0]), bytes_path=float(path[1]), unsafe=unsafe, cores=(cpu(b) - cpu(a)) / max(b["t"] - a["t"], 1),
                rss=max(num(t["peak_rss_bytes"]) or 0 for t in T) / 2**20, metrics_ms=q("metrics_ns"), update_ms=q("update_ns"))

# The two trigger rules of 7.3, replayed on a run no tuner touched. This mirrors tuner/trigger.go and signal.go.
RULES = (("noise: 20 %, median of 3, twice", .20, 2, True), ("FrameMQ's 40 %, once", .40, 1, False))

def intervals(rows):  # 2 s readings: end time, p99, delivered share
    out = []
    for a, b in zip(rows[::2], rows[1::2]):
        n = a["n"] + b["n"]; sent = a["sent"] + b["sent"]
        out.append((b["t"], sum(x["p99"] * x["n"] for x in (a, b) if x["n"]) / n if n else 0.0, (a["got"] + b["got"]) / sent if sent else 1.0))
    return out

def firings(I, delta, k, smooth, obj):  # times at which the trigger leaves Hold
    base, last, on, streak, out = [], [], False, 0, []
    for t, p, share in I:
        if p: last = (last + [p])[-3:]
        sig = (sorted(last)[len(last) // 2] if last else 0) if smooth else p
        missed = sig > obj or share < 0.95
        ref = float(np.median(base)) if len(base) >= 5 else 0
        stay = missed if on else not (missed or ref and sig > ref * (1 + delta))
        streak = 0 if stay else streak + 1; was = on
        if streak >= k:
            on, streak = not on, 0
            if on: out.append(t)
        if not on:
            if was: base = []
            if p: base = (base + [p])[-30:]
    return out

def collect(root, map_root=None):
    """Everything the tables and figures need."""
    m, runs = load(root); planned = [r for r in m["runs"] if r["stage"] == "grid"]
    runs = [r for r in runs if r["m"]["stage"] == "grid"]; notes = []
    ok = lambda r: not (os.path.exists(r["dir"] + "/driver.json") and json.load(open(r["dir"] + "/driver.json")).get("tuner_error"))
    G = {(r["m"]["condition"], r["m"]["rep"], r["m"]["arm"]): r for r in runs if ok(r)}
    aims = [r["targets"] for r in planned if r.get("targets")]
    if not G or not aims: raise SystemExit("no completed grid runs with an objective in this campaign")
    obj = secs(aims[0]["objective"]) * 1e3
    X = {k: measure(r, obj) for k, r in G.items()}
    for k, r in G.items(): X[k]["log"] = tuner_log(r, obj) if r["tun"] else None
    for r in planned:
        if (r["condition"], r["rep"], r["arm"]) not in G: notes.append(f"{r['id']}: not completed; its block is left out of comparisons that need it")
    for (c, i, a), x in sorted(X.items()):
        r = G[c, i, a]; ident = r["m"]["id"]
        if x["n"] < 0.95 * x["want"]: notes.append(f"{ident}: only {x['n']} of {x['want']} disturbed seconds recorded")
        if x["silent"]: notes.append(f"{ident}: {x['silent']} disturbed seconds completed no calls (counted as over the objective, absent from the jitter)")
        bad = sum(bool(e.get("error")) for e in r["R"]["events"]) + sum(bool(t.get("update_error")) and t["state"] != "error" for t in r["tun"])
        if bad: notes.append(f"{ident}: {bad} setting or load changes failed")
        if a == "R" and (c, i, "GA") in X:
            A, B = ({round(y["t"]): y["cfg"] for y in X[c, i, z]["secs"]} for z in ("GA", "R")); both = A.keys() & B.keys()
            same = sum(A[t] == B[t] for t in both) / max(len(both), 1)
            if same < 0.95: notes.append(f"{ident}: on GA's setting in only {same:.0%} of seconds, so the last three terms mix")
    M = Map(map_root) if map_root else None
    if M:
        if abs(M.m["capacity"] / m["capacity"] - 1) > 1e-3: notes.append(f"the map was planned at another capacity ({M.m['capacity']:.0f} against {m['capacity']:.0f} msg/s): it is from another session, so E mixes hosts")
        rates = {round(np.median([y["sent"] for y in x["window"]])) for k, x in X.items() if k[0] in ("steady", "step")}
        if not M.cells or not M.rates_fit(rates): raise SystemExit("the map does not hold the grid's loads; plan it with --stages map and the grid's own --disturbed-from")
        rng = np.random.default_rng(SEED)
        for (c, i, a) in list(X):
            if a in ("S", "F", "R") and c in ("steady", "step"):  # the map holds only their loads
                p, sunk, far = composite(X[c, i, a], M, rng)
                X[c, i, a]["free"] = dict(score_draws(p, obj), calm=score_draws(p[:, ~sunk], obj), far=far, sunk=float(sunk.mean()))
    return dict(m=m, obj=obj, commits=aims[0]["commit_target"], G=G, X=X, notes=notes, M=M, planned=len(planned), conds=[c for c in ("steady", "step", "ramp", "noise") if any(k[0] == c for k in X)])

def values(D, c, key, only_calm=False):  # {(arm, block): metric}, with E built from R
    v = {}
    for (cc, i, a), x in D["X"].items():
        if cc != c: continue
        v[a, i] = score(calm(x["window"]), D["obj"])[key] if only_calm else x[key]
        if a == "R" and "free" in x: v["E", i] = (x["free"]["calm"] if only_calm else x["free"])[key]
    return v

def blocks_with(v, arms): return sorted({i for _, i in v if all((a, i) in v for a in arms)})

def ci(t, f="{:+.2f}"): return f"{f.format(t[0])} [{f.format(t[1])}, {f.format(t[2])}]"

def report(D):
    X, obj, m = D["X"], D["obj"], D["m"]
    print(f"capacity {m['capacity']:.0f} msg/s, objective p99 <= {obj:.1f} ms, step to {m.get('disturbed_load') or 0:g} of capacity; {len(D['G'])} of {D['planned']} runs complete")
    print("\nRUN CHECKS\n" + ("\n".join("  ! " + n for n in D["notes"]) or "  no problems"))
    for c in D["conds"]:
        arms = [a for a in ORDER if any(k[0] == c and k[2] == a for k in X)]; n = {a: sum(k[0] == c and k[2] == a for k in X) for a in arms}
        print(f"\n{c.upper()}, disturbed window: median over runs [95 % interval], ms unless named")
        print(f"  {'':<4}{'runs':>4} {'IQR of p99':>26} {'mean excess':>26} {'median second':>20} {'worst':>7} {'s over':>7} {'delivered':>9} {'commits/s':>9} {'adapt s':>8} {'recover s':>9}")
        for a in arms:
            g = lambda k: [x[k] for (cc, _, aa), x in X.items() if cc == c and aa == a]
            def when(k):  # a run that never adapts counts as longer than any that does
                v = sorted(math.inf if t is None else t for t in g(k)); mid = v[len(v) // 2]; return "never" if mid == math.inf else f"{mid:.0f}"
            print(f"  {a:<4}{n[a]:>4} {ci(boot(g('iqr')), '{:.2f}'):>26} {ci(boot(g('excess')), '{:.2f}'):>26} {ci(boot(g('med')), '{:.1f}'):>20} {np.median(g('worst')):7.0f} {np.median(g('over')):7.0f} {np.median(g('delivered')):9.3f} {np.median(g('commits')):9.0f} {when('up') if c != 'steady' else '-':>8} {when('down') if c != 'steady' else '-':>9}")
        base = np.median([x["iqr"] for (cc, _, a), x in X.items() if cc == c and a == "S"] or [float("nan")]); k = n.get("S", 0)
        if k: print(f"  Smallest IQR change {k} repetitions resolve at S's own noise: {2.8 * JITTER_CV * math.sqrt(2 / k) * base:.2f} ms ({2.8 * JITTER_CV * math.sqrt(2 / k):.0%} of S). Anything smaller is not resolved, not absent.")

    print("\nDECOMPOSITION of GA - S, paired within blocks: median [95 % interval]. The terms add up within each block; their medians need not.")
    if not D["M"]: print("  no --map, so trying settings and switching stay one term")
    for c in D["conds"]:
        for key, name in METRICS:
            for only, label in ((False, ""), (True, ", without overloaded seconds")):
                v = values(D, c, key, only); B = blocks_with(v, "SFR") ; B = [i for i in B if ("GA", i) in v]
                if not B: continue
                gone = "; overloaded: " + ", ".join(f"{a} {np.median([sum(late(D['X'][c, i, a]['window'])) for i in B]):.0f} s" for a in ("S", "F", "R", "GA")) if only else ""
                print(f"  {c}, {name}{label} (ms), {len(B)} blocks{gone}")
                for t, d in terms(v, B): print(f"    {t:<34}{ci(boot(d)):>32}")
    if D["M"]:
        print("\nMAP CHECK: E's method applied to runs that never move should give back what they measured")
        for c in D["conds"]:
            for a in "SF":
                g = [x for (cc, _, aa), x in X.items() if cc == c and aa == a]
                if g and "free" in g[0]: print(f"  {c} {a}: IQR {np.median([x['free']['iqr'] for x in g]):.2f} against {np.median([x['iqr'] for x in g]):.2f} ms; excess {np.median([x['free']['excess'] for x in g]):.2f} against {np.median([x['excess'] for x in g]):.2f} ms")
            g = [x["free"] for (cc, _, aa), x in X.items() if cc == c and aa == "R" and "free" in x]
            if g: print(f"  {c} R: {np.mean([x['sunk'] for x in g]):.0%} of its seconds sit at settings that cannot carry the load; mean distance to the nearest measured setting {np.mean([x['far'] for x in g]):.2f} (a x1.41 step is 0.06)")

    print("\nTUNER DESIGNS: how many times larger the metric is, paired within blocks. The interaction is always-on's penalty for global over its penalty for small steps.")
    for c in D["conds"]:
        for key, name in METRICS:
            v = values(D, c, key); B = blocks_with(v, ("GA", "GT", "LA", "LT"))
            if not B: print(f"  {c}: needs GA, GT, LA and LT in one block"); break
            print(f"  {c}, {name}, {len(B)} blocks: " + "; ".join(f"{t} x{ci(tuple(math.exp(z) for z in boot(d)), '{:.2f}')}" for t, d in effects(v, B)))

    print("\nSAFETY AND COST: median per run. Unsafe: 2 s intervals over the objective that follow a move made while within it.")
    print(f"  {'':<12}{'moves':>6} {'unsafe':>7} {'wait path':>10} {'bytes path':>11} {'tuner cores':>12} {'MiB':>5} {'Metrics ms':>11} {'Update ms':>10} {'broker CPU us/msg':>18}")
    for c in D["conds"]:
        for a in ORDER:
            g = [x for (cc, _, aa), x in X.items() if cc == c and aa == a]
            if not g: continue
            us = np.median([x["cpu"] / max(np.mean([y["got"] for y in x["window"]]), 1) * 1e6 for x in g]); L = [x["log"] for x in g if x["log"]]
            q = lambda k: float(np.median([l[k] for l in L]))
            print(f"  {c:<7}{a:<5}" + (f"{q('moves'):6.0f} {q('unsafe'):7.0f} {q('wait_path'):10.2f} {q('bytes_path'):11.2f} {q('cores'):12.3f} {q('rss'):5.0f} {q('metrics_ms'):11.1f} {q('update_ms'):10.1f}" if L else f"{'-':>6} {'-':>7} {'-':>10} {'-':>11} {'-':>12} {'-':>5} {'-':>11} {'-':>10}") + f" {us:18.2f}")

    print("\nTRIGGER RULES, replayed on S and N, which never move")
    for name, delta, k, smooth in RULES:
        line = []
        for c in D["conds"]:
            g = [(r, X[key]) for key, r in D["G"].items() if key[0] == c and key[2] in "SN"]
            if not g or c not in ("steady", "step"): continue
            fired = [firings(intervals(x["secs"]), delta, k, smooth, obj) for _, x in g]
            if c == "steady": line.append(f"steady: {np.mean([len(f) for f in fired]) * 240 / secs(g[0][0]['m']['duration']):.1f} false alarms per 4 min over {len(g)} runs")
            else:
                at = secs(g[0][0]["m"]["disturb_at"]); lag = [next((t - at for t in f if t > at), math.inf) for f in fired]
                line.append(f"step: noticed in {sum(t < math.inf for t in lag)} of {len(g)}, median after {np.median(lag):.0f} s; {np.mean([sum(t <= at for t in f) for f in fired]):.1f} alarms before it")
        print(f"  {name:<34}" + "; ".join(line))

def rivals(D):
    """Every arm against LT within its block: does tuning beat a good fixed setting, and does the choice of search matter? Then what the score-driven searches found."""
    X = D["X"]
    print("\nRIVALS against LT (triggered, small steps), paired within blocks: rival minus LT, median [95 % interval]. Positive favours LT.")
    for c in D["conds"]:
        for a in ("S", "W", "GA", "GC", "RS", "SB"):
            B = sorted({i for (cc, i, aa) in X if cc == c and aa == a and (c, i, "LT") in X})
            if not B: continue
            d = lambda k: boot([X[c, i, a][k] - X[c, i, "LT"][k] for i in B])
            print(f"  {c:<7}{a:<4}{len(B)} blocks: s over {ci(d('over'), '{:+.0f}')}; mean excess {ci(d('excess'))} ms; IQR {ci(d('iqr'))} ms; commits/s {ci(d('commits'), '{:+.0f}')}   {NAME[a]}")
    print("\nSEARCH QUALITY: median fitness of the settings scored in each half of the disturbed window, lower is better. A search that learns improves; random search is the yardstick.")
    for c in D["conds"]:
        for a in ("GA", "GC", "RS"):
            g = [x["log"]["found"] for (cc, _, aa), x in X.items() if cc == c and aa == a and x["log"]]
            if g: print(f"  {c:<7}{a:<4}first half {np.nanmedian([f[0] for f in g]):.2f}, second half {np.nanmedian([f[1] for f in g]):.2f}   {NAME[a]}")

def write_csv(D, path):
    keys = ["iqr", "excess", "med", "p99", "p50", "worst", "over", "dp50", "sd", "delivered", "commits", "cpu", "up", "down"]; logs = ["moves", "unsafe", "wait_path", "bytes_path", "cores", "rss", "metrics_ms", "update_ms"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n"); w.writerow(["condition", "block", "arm"] + keys + logs)
        for (c, i, a), x in sorted(D["X"].items(), key=lambda kv: kv[0]):
            w.writerow([c, i, a] + ["" if x[k] is None else round(x[k], 4) for k in keys] + [round(x["log"][k], 4) if x["log"] else "" for k in logs])

if __name__ == "__main__":
    p = argparse.ArgumentParser(); p.add_argument("grid"); p.add_argument("--map"); p.add_argument("--csv")
    a = p.parse_args(); D = collect(a.grid, a.map); report(D); rivals(D)
    if a.csv: write_csv(D, a.csv)
