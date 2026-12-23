"""The workload check (EXPERIMENT.md §10): does the fixed setting W still meet the objective when the load or the workload changes, and if not, does another setting?
Usage: python shift.py <campaign with 0b runs of S> <0c campaign>..."""
from load import *
from measure import *

W, OK = (10e6, 65536), 0.95   # the fixed rival; the least share of the load a setting must deliver

def objective(root):  # as phase0's readTargets
    return 1.1 * st.median(r["P"]["latency"]["p99_ns"] / 1e6 for r in load(root)[1] if r["m"]["stage"] == "0b" and r["m"]["arm"] == "S")

def reading(r):  # one run after its warm-up
    S = [x for x in r["rows"] if x["phase"] == "measure"][round(secs(r["m"]["warmup"])):]
    p = [ms(x["produce_p99_ns"]) if num(x["produce_samples"]) else math.inf for x in S]; total = lambda k: sum(num(x[k]) or 0 for x in S)
    return dict(p99=st.median(p), share=total("produce_msgs_per_sec") / total("offered_msgs_per_sec"), commits=total("wal_commits_per_sec") / len(S), p=p)

def verdict(runs, obj):  # late means the median second is over the objective, as in the pilot's first gate
    good = [x["p99"] <= obj and x["share"] >= OK for x in runs]
    return "meets" if all(good) else "mixed" if any(good) else "misses"

def cases(root):  # {(workers, batch, size, load): {setting: [readings]}}
    out = {}
    for r in load(root)[1]:
        m = r["m"]; f = r["R"]["spec"]["flush"]
        if m["stage"] == "0c": out.setdefault((m["workers"], m["batch"], m["msg_size"], m["load"]), {}).setdefault((secs(f["max_wait"]) * 1e9, f["max_bytes"]), []).append(reading(r))
    return out

def report(roots, obj):
    print(f"objective p99 <= {obj:.1f} ms"); found = []
    for root in roots:
        for (n, b, size, l), cells in sorted(cases(root).items()):
            print(f"\n{n} producers x {b} messages of {size} B, {l:g} of this workload's capacity")
            for cfg, runs in sorted(cells.items(), reverse=True):
                print(f"  {cfg[0] / 1e6:>4g} ms / {cfg[1] / 1024:>4.0f} KiB  {verdict(runs, obj):<7} median second " + ", ".join(f"{x['p99']:.1f}" for x in runs) + " ms; over in " + ", ".join(f"{np.mean(np.array(x['p']) > obj):.0%}" for x in runs)
                      + f"; delivered {min(x['share'] for x in runs):.3f}; {np.mean([x['commits'] for x in runs]):.0f} commits/s")
            works = {c: np.mean([x["commits"] for x in r]) for c, r in cells.items() if verdict(r, obj) == "meets"}
            fixed = next((v for c, v in cells.items() if abs(c[0] - W[0]) < 1 and c[1] == W[1]), None)
            if fixed is None: continue
            v = verdict(fixed, obj); best = min(works, key=works.get) if works else None; name = f"{best[0] / 1e6:g} ms / {best[1] / 1024:.0f} KiB" if best else None
            if v == "misses" and best: text = f"the fixed setting fails and {name} works: a case for tuning"; found.append((n, b, size, l))
            elif v == "meets": text = f"the fixed setting works, at {np.mean([x['commits'] for x in fixed]) / works[best]:.2f}x the commits of the cheapest one that does ({name})"
            else: text = "no tested setting works" if not best else f"unclear: the fixed setting's runs disagree ({name} works)"
            print("  -> " + text)
    print(f"\n{len(found)} case(s) where the fixed setting fails and another works")
    return found

if __name__ == "__main__": report(sys.argv[2:], objective(sys.argv[1]))
