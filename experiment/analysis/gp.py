"""Fits the Gaussian processes of arm SB (tuner/bo.go, EXPERIMENT.md §7.5) to Phase 0, by marginal likelihood. Usage: python gp.py ../runs/phase0"""
from grid import *

OBJECTIVE, CAP = 11.9, math.log(4)   # Phase 0's objective in ms; bo.go's cap
_, runs = load()

noise = []
for r in runs:  # scatter of a 2 s interval's p99 within a steady run, in logs
    if r["m"]["stage"] != "0b": continue
    S = [(ms(x["produce_p99_ns"]), num(x["produce_samples"]) or 0) for x in r["rows"] if x["phase"] == "measure"][5:]
    p = [np.average([a[0], b[0]], weights=[a[1], b[1]]) for a, b in zip(S[::2], S[1::2]) if a[1] and b[1]]
    noise.append(np.std(np.log(p)))
print(f"noise of one reading, ln p99: {np.median(noise):.2f} (median of {len(noise)} runs)")

at, load_, latency, commits = [], [], [], []
for r in runs:
    if r["m"]["stage"] != "0c": continue
    S = [x for x in r["rows"] if x["phase"] == "measure" and num(x["produce_samples"])][5:]; f = r["R"]["spec"]["flush"]
    at.append(unit((secs(f["max_wait"]) * 1e9, f["max_bytes"]))); load_.append(math.log(r["m"]["load"]))
    latency.append(min(math.log(np.average([ms(x["produce_p99_ns"]) for x in S], weights=[num(x["produce_samples"]) for x in S]) / OBJECTIVE), CAP))
    commits.append(math.log(np.mean([num(x["wal_commits_per_sec"]) for x in S])))
at, load_ = np.array(at), np.array(load_)
near = ((at[:, None] - at[None]) ** 2).sum(-1); apart = (load_[:, None] - load_[None]) ** 2

def misfit(y, amp, reach, ctx, sd):  # negative log marginal likelihood
    K = amp**2 * np.exp(-near / reach**2 / 2 - apart / ctx**2 / 2) + sd**2 * np.eye(len(y))
    return (y @ np.linalg.solve(K, y) + np.linalg.slogdet(K)[1]) / 2

for name, y, used in (("ln(p99 / objective)", np.array(latency), (1, .4, 1)), ("ln commits/s", np.array(commits) - np.mean(commits), (1, .4, 2))):
    fits = sorted((misfit(y, a, l, c, .1), a, l, c) for a in (.3, .5, .7, 1, 1.5, 2) for l in (.2, .3, .4, .5, .7, 1) for c in (.35, .5, .7, 1, 1.4, 2))
    print(f"{name}: best amplitude {fits[0][1]}, reach {fits[0][2]}, load {fits[0][3]}; bo.go uses {used}, {misfit(y, *used, .1) - fits[0][0]:.1f} worse in log likelihood")
