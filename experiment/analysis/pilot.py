"""Pilot: run checks, latency and jitter per arm, the two go/no-go gates, and a first decomposition. Usage: python pilot.py <campaign>"""
from load import *
from measure import *

m, runs = load()
G = {}
for r in runs:
    d = f"{ROOT}/{r['m']['id']}/driver.json"
    failed = json.load(open(d)).get("tuner_error") if os.path.exists(d) else None
    if r["m"]["stage"] == "grid" and not failed: G[r["m"]["condition"], r["m"]["rep"], r["m"]["arm"]] = r
planned = [r for r in m["runs"] if r["stage"] == "grid"]
if not G: raise SystemExit("no completed grid runs in this campaign")
aims = [r["targets"] for r in planned if r.get("targets")]
if not aims: raise SystemExit("this campaign has no tuner run, so it carries no objective")
OBJ, COMMITS = secs(aims[0]["objective"]) * 1e3, aims[0]["commit_target"]
print(f"capacity {m['capacity']:.0f} msg/s, objective p99 <= {OBJ:.1f} ms, commit target {COMMITS:.0f}/s, step to {m.get('disturbed_load') or 0:g} of capacity; {len(G)} of {len(planned)} runs complete")
M = {k: measure(r, OBJ) for k, r in G.items()}
ORDER = ["S", "N", "F", "R", "GA", "GT", "LA", "LT"]
TUNERS = ("GA", "GT", "LA", "LT")
arms = [a for a in ORDER if any(k[2] == a for k in G)]

print("\nRUN CHECKS")
notes = [f"{r['id']}: not completed" for r in planned if (r["condition"], r["rep"], r["arm"]) not in G]
for (c, rep, arm), r in sorted(G.items()):
    i, x, ev = r["m"]["id"], M[c, rep, arm], r["R"].get("events") or []
    if x["n"] < 0.95 * x["want"]: notes.append(f"{i}: only {x['n']} of {x['want']} disturbed seconds recorded")
    if x["silent"]: notes.append(f"{i}: {x['silent']} disturbed seconds completed no calls (counted as over the objective)")
    bad = [e for e in ev if e.get("error")]
    if bad: notes.append(f"{i}: {len(bad)} scheduled steps failed, first: {bad[0]['error']}")
    late = max((e["t"] - ev[0]["t"] - secs(e["at"]) + secs(ev[0]["at"]) for e in ev), default=0)
    if late > 0.25: notes.append(f"{i}: a scheduled step ran {late * 1e3:.0f} ms late")
    refused = [t for t in r["tun"] if t.get("update_error") and t.get("state") != "error"]
    if refused: notes.append(f"{i}: {len(refused)} of the tuner's updates failed, first: {refused[0]['update_error']}")
    if arm == "R" and (c, rep, "GA") in M:
        A = {round(y["t"]): y["cfg"] for y in M[c, rep, "GA"]["secs"]}; B = {round(y["t"]): y["cfg"] for y in x["secs"]}
        both = A.keys() & B.keys(); same = sum(A[t] == B[t] for t in both) / max(len(both), 1)
        print(f"  {i} was on GA's setting in {same:.0%} of seconds")
        if same < 0.95: notes.append(f"{i}: matched GA's setting in only {same:.0%} of seconds, so R - F and GA - R mix")
    if arm in TUNERS:
        W = window(x["secs"], secs(r["m"]["disturb_at"]), secs(r["m"]["recover_at"]))
        tried = sum(t["decision"].startswith("apply:") for t in r["tun"]); weak = sum(y["got"] < 0.95 * y["sent"] for y in W) / len(W)
        print(f"  {i} made {tried} moves and delivered under 95 % of the load in {weak:.0%} of disturbed seconds")
    if arm == "F": print(f"  {i} held {r['R']['spec']['flush']['max_wait']} / {r['R']['spec']['flush']['max_bytes'] / 1024:.0f} KiB")
print("\n".join("  ! " + n for n in notes) if notes else "  no problems")

conds = sorted({k[0] for k in G})
reps = lambda c, arm: sorted(k[1] for k in M if k[0] == c and k[2] == arm)
got = lambda c, arm, key: [M[c, i, arm][key] for i in reps(c, arm)]
show = lambda v: "never" if v is None else f"{v:.0f}"
for c in conds:
    print(f"\n{c.upper()}: disturbed window, one line per run (ms unless named)")
    print(f"  {'arm':<4}{'rep':>3} {'IQR p99':>8} {'excess':>7} {'s over':>7} {'p99':>7} {'median':>7} {'worst':>8} {'p50':>6} {'|dp50|':>7} {'sd p99':>7} {'deliv':>6} {'cmt/s':>6} {'cpu':>5} {'adapt s':>8} {'recover s':>9}")
    for arm in arms:
        for i in reps(c, arm):
            x = M[c, i, arm]
            print(f"  {arm:<4}{i:>3} {x['iqr']:8.2f} {x['excess']:7.2f} {x['over']:>3}/{x['n']:<3} {x['p99']:7.1f} {x['med']:7.1f} {x['worst']:8.1f} {x['p50']:6.2f} {x['dp50']:7.2f} {x['sd']:7.2f} {x['delivered']:6.3f} {x['commits']:6.0f} {x['cpu']:5.2f} {show(x['up']):>8} {show(x['down']):>9}")

def gates(c):
    if not reps(c, "S"): return print("  S has no completed run")
    miss = [M[c, i, "S"]["p99"] / OBJ - 1 for i in reps(c, "S")]
    mid = [M[c, i, "S"]["med"] / OBJ - 1 for i in reps(c, "S")]; typical = [v > 0 for v in mid]
    ok = all(typical)
    print(f"  1. S is over the objective in its median second, in every run: {'PASS' if ok else 'FAIL'}")
    print(f"     median second against the objective: {', '.join(f'{v:+.0%}' for v in mid)}; p99: {', '.join(f'{v:+.0%}' for v in miss)}")
    if not ok: print("     raise the disturbed load (--disturbed-load) before running the grid")
    if not reps(c, "GA"): return print("  GA has no completed run")
    s, g = got(c, "S", "iqr"), got(c, "GA", "iqr")
    need = 2.8 * JITTER_CV * math.sqrt(1 / len(s) + 1 / len(g)); ratio = st.mean(g) / st.mean(s) - 1
    ok = min(g) > max(s) and ratio > need
    print(f"  2. GA's jitter stands clear of S's: {'PASS' if ok else 'FAIL'}")
    print(f"     IQR of p99: GA {', '.join(f'{v:.2f}' for v in g)} against S {', '.join(f'{v:.2f}' for v in s)} ms; mean {ratio:+.0%}, needs over {need:+.0%} and every GA run above every S run")
print("\nGO / NO-GO")
gates("step") if "step" in conds else print("  needs the step condition")

print("\nDECOMPOSITION of GA - S, within each block. Two blocks are a hint, not a result.")
for c in conds:
    for key, name in (("iqr", "IQR of per-second p99"), ("excess", "mean excess over the objective")):
        blocks = [i for i in reps(c, "GA") if all((c, i, a) in M for a in "SFR")]
        if not blocks: continue
        v = lambda a: np.array([M[c, i, a][key] for i in blocks])
        watch = v("N") - v("S") if all((c, i, "N") in M for i in blocks) else None
        terms = ([("watching (N - S)", watch)] if watch is not None else []) + [("GA's final setting (F - S)", v("F") - v("S")), ("moving and trying (R - F)", v("R") - v("F")),
                 ("feedback (GA - R - (N - S))", v("GA") - v("R") - watch) if watch is not None else ("watching and feedback (GA - R)", v("GA") - v("R")), ("total (GA - S)", v("GA") - v("S"))]
        print(f"  {c}, {name} (ms)" + "".join(f"{'rep ' + str(i):>9}" for i in blocks) + f"{'median':>9}")
        for label, t in terms: print(f"    {label:<32}" + "".join(f"{x:+9.2f}" for x in t) + f"{np.median(t):+9.2f}")
