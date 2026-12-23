"""Per-second readings of a run and the metrics of EXPERIMENT.md §9, shared by pilot.py and grid.py."""
import re
import numpy as np
from load import num

JITTER_CV = 0.13   # run-to-run CV of S's interquartile range in 0b (9)
STREAK = 5         # seconds in a row within the objective that count as adapted (9)
UNIT = {"h": 3600, "m": 60, "s": 1, "ms": 1e-3, "us": 1e-6, "µs": 1e-6, "ns": 1e-9}

def secs(text):  # a Go duration, e.g. 1m0s or 11.901ms
    return sum(float(n) * UNIT[u] for n, u in re.findall(r"([\d.]+)(ms|us|µs|ns|h|m|s)", text))

def ms(x): return num(x) / 1e6 if num(x) is not None else float("nan")

def seconds(r):  # one row per measured second, t on the measure clock that schedules use
    ev = r["R"]["events"][0]
    lag = ev["t"] - secs(ev["at"])
    return [dict(t=float(x["t"]) - lag, p50=ms(x["produce_p50_ns"]), p99=ms(x["produce_p99_ns"]), n=num(x["produce_samples"]) or 0,
                 got=num(x["produce_msgs_per_sec"]) or 0, sent=num(x["offered_msgs_per_sec"]) or 0, owed=num(x.get("send_backlog_msgs")) or 0,
                 commits=num(x["wal_commits_per_sec"]), cpu=num(x["broker_cpu_cores"]),
                 cfg=(num(x["cfg_max_flush_wait_ns"]), num(x["cfg_max_flush_bytes"]))) for x in r["rows"] if x["phase"] == "measure"]

def window(S, a, b): return [x for x in S if a < x["t"] - 0.5 <= b]

def adapt(S, edge, end, obj):  # seconds from an edge until p99 stays within the objective; None if it never does
    W = window(S, edge, end)
    for i in range(len(W) - STREAK + 1):
        if all(x["p99"] <= obj for x in W[i:i + STREAK]): return max(W[i]["t"] - 1 - edge, 0)

def score(W, obj):  # latency and jitter of a list of seconds
    called = [x for x in W if x["n"] > 0]
    p = np.array([x["p99"] for x in called])
    return dict(p99=float(np.average(p, weights=[x["n"] for x in called])), med=float(np.median(p)), worst=float(p.max()),
                iqr=float(np.subtract(*np.percentile(p, [75, 25]))), excess=float(np.maximum(p - obj, 0).mean()), over=int((p > obj).sum()) + len(W) - len(called),
                silent=len(W) - len(called), sd=float(p.std(ddof=1)), n=len(W))

def measure(r, obj):
    m, S = r["m"], seconds(r)
    a, b, end = secs(m["disturb_at"]), secs(m["recover_at"]), secs(m["duration"])
    W = window(S, a, b)
    called = [x for x in W if x["n"] > 0]
    if len(called) < 4: raise SystemExit(f"{m['id']}: only {len(called)} seconds with calls in the disturbed window")
    q = np.array([x["p50"] for x in called])
    mean = lambda k: float(np.mean([x[k] for x in W if x[k] is not None]))
    return dict(score(W, obj), p50=float(np.median(q)), dp50=float(np.abs(np.diff(q)).mean()), want=round(b - a),
                delivered=sum(x["got"] for x in W) / max(sum(x["sent"] for x in W), 1), commits=mean("commits"), cpu=mean("cpu"),
                up=adapt(S, a, b, obj), down=adapt(S, b, end, obj), secs=S, window=W)
