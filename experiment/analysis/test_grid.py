"""Checks grid.py on made-up campaigns whose answers are known, and its trigger against tuner/trigger.go's figures on Phase 0. Usage: python test_grid.py"""
import contextlib, csv, glob, io, json, math, os, sys, tempfile
from datetime import datetime, timezone

sys.argv = [sys.argv[0], "unused"]
import numpy as np
import grid
from grid import *

LAG, START = 0.1, datetime(2027, 1, 1, tzinfo=timezone.utc)
A, B = (10_000_000, 4 << 20), (50_000_000, 4 << 20)   # a setting that carries the load, and one that collapses
HEAD = "t,phase,offered_msgs_per_sec,produce_msgs_per_sec,produce_samples,produce_p50_ns,produce_p99_ns,send_backlog_msgs,wal_commits_per_sec,broker_cpu_cores,cfg_max_flush_wait_ns,cfg_max_flush_bytes".split(",")

def write_run(root, run, seconds, tuner=(), start=A):
    """seconds: (p99 ms, setting, offered, delivered share, backlog) per second."""
    bench = f"{root}/{run['id']}/bench/b"; os.makedirs(bench)
    events = [dict(t=60 + LAG, at="1m0s", key="rate", value="1")] if run["stage"] == "grid" else []
    json.dump(dict(complete=True, started_at="2027-01-01T00:00:00.123456789Z", events=events, spec=dict(flush=dict(max_wait=f"{start[0] / 1e3:g}µs", max_bytes=start[1])),
                   metrics=dict(producers={}, resources=dict(broker={}))), open(bench + "/result.json", "w", encoding="utf-8"), ensure_ascii=False)
    with open(bench + "/series.csv", "w", newline="") as f:
        w = csv.writer(f); w.writerow(HEAD)
        for i, (p, cfg, sent, share, owed) in enumerate(seconds): w.writerow([i + 1 + LAG, "measure", sent, sent * share, 100, p * 5e5, p * 1e6, owed, 500, 0.5, *cfg])
    if tuner:
        with open(f"{root}/{run['id']}/tuner.csv", "w", newline="") as f:
            w = csv.writer(f); w.writerow("wall_ns,metrics_ns,p99_ns,fitness,state,decision,wait_ns,bytes,update_ns,update_error,cpu_user_s,cpu_sys_s,peak_rss_bytes".split(","))
            for t, p, decision, cfg in tuner: w.writerow([int((START.timestamp() + 0.123456 + LAG + t) * 1e9), 1e6, p * 1e6, 4 if t <= 120 else 2, "adapt", decision, *cfg, 1e6, "", t * 0.01, 0, 1 << 20])

def campaign(root, arms, second, cond="step", reps=5, tuner=None, skip=()):
    runs = []; os.makedirs(root)
    for rep in range(1, reps + 1):
        for arm in arms:
            run = dict(id=f"grid-{cond}-{arm}-r{rep:02d}", stage="grid", arm=arm, condition=cond, rep=rep, duration="4m0s", disturb_at="1m0s", recover_at="3m0s", rate=1000)
            if arm in ("GA", "GC", "RS", "SB", "GT", "LA", "LT"): run["targets"] = dict(objective="1ms", commit_target=500)
            runs.append(run)
            if (arm, rep) not in skip: write_run(root, run, [second(arm, t, rep) for t in range(240)], tuner(arm) if tuner else ())
    json.dump(dict(capacity=4000, disturbed_load=0.9, runs=runs), open(root + "/manifest.json", "w"))

def settings_map(root, capacity=4000):
    runs = []; os.makedirs(root)
    for rate in (1000, 3600):
        for cfg in (A, B):
            sunk = cfg == B and rate == 3600
            run = dict(id=f"0c-{rate}-{cfg[0]}", stage="0c", rate=rate, warmup="5s"); runs.append(run)
            write_run(root, run, [(100.0 * (k + 1) if sunk else 5.0 if k > 4 else 900.0, cfg, rate, 0.4 if sunk else 1, 0) for k in range(20)], start=cfg)
    json.dump(dict(capacity=capacity, runs=runs), open(root + "/manifest.json", "w"))

# GA and R spend 4 s at A, then 4 s at B, all through the step. Held still, A gives 5 ms and B 100, 200, 300, 400 ms. Switching adds 3 ms to every second.
def second(arm, t, rep):
    high = 60 <= t < 180; sent = 3600 if high else 1000
    if arm in ("GA", "R") and high:
        k = (t - 60) % 8; at_b = k >= 4; p = (100 * (k - 3) if at_b else 5) + 3 + (0.75 if arm == "GA" else 0)
        return p, B if at_b else A, sent, 0.4 if at_b else 1, 900 if at_b else 0
    return {"S": 5, "N": 5.5, "F": 4}.get(arm, 5), A, sent, 1, 0

def term(D, key, name, only=False):
    v = values(D, "step", key, only); return boot(dict(terms(v, blocks_with(v, ("S", "F", "R", "GA"))))[name])[0]

with tempfile.TemporaryDirectory() as tmp:
    campaign(tmp + "/g", ("S", "N", "F", "R", "GA"), second); settings_map(tmp + "/m")
    D = collect(tmp + "/g", tmp + "/m"); report(D); assert not D["notes"], D["notes"]
    near = lambda got, want: math.isclose(got, want, abs_tol=0.01) or sys.exit(f"got {got}, want {want}")
    near(term(D, "excess", "observing (N - S)"), 0.5)
    near(term(D, "excess", "final setting (F - S)"), -1)
    near(term(D, "excess", "trying settings (E - F)"), (4 * 5 + 1000) / 8 - 4)         # E is A's 5 ms and B's growing latency, matched by age
    near(term(D, "excess", "switching and backlog (R - E)"), 3)
    near(term(D, "excess", "feedback (GA - R - (N - S))"), 0.25)
    near(term(D, "excess", "total (GA - S)"), (4 * 5 + 1000) / 8 + 3.75 - 5)
    near(term(D, "excess", "trying settings (E - F)", True), 1)                       # without overloaded seconds only A is left
    near(D["X"]["step", 1, "R"]["free"]["sunk"], 0.5); near(D["X"]["step", 1, "S"]["free"]["excess"], 4)
    assert len(late(D["X"]["step", 1, "R"]["window"])) == 120 and sum(late(D["X"]["step", 1, "R"]["window"])) == 60 + 14

    # Damage: a missing run takes its block out, and a map from another session is flagged.
    campaign(tmp + "/hole", ("S", "F", "R", "GA"), second, skip={("F", 2)}); settings_map(tmp + "/far", 3000)
    H = collect(tmp + "/hole", tmp + "/far"); v = values(H, "step", "iqr")
    assert blocks_with(v, "SFR") == [1, 3, 4, 5] and any("F-r02: not completed" in n for n in H["notes"]) and any("another session" in n for n in H["notes"]), H["notes"]

    # The 2x2: jitters of 8, 4, 4 and 1 ms. Both factors multiply by sqrt(8); always-on costs global search x2 and small steps x4.
    spread = dict(S=1, GA=8, GT=4, LA=4, LT=1)
    moves = [(t, 0.5 if t != 104 else 2, "apply:faster" if t in (100, 110) else "hold", A if t < 100 else B) for t in range(2, 240, 2)]
    moves = [(t, {102: 3, 104: 2, 106: 0.5, 108: 4, 112: 5}.get(t, 0.5), d, c) for t, _, d, c in moves]
    campaign(tmp + "/f", tuple(spread), lambda arm, t, rep: (10 + t % 2 * spread[arm], A, 3600 if 60 <= t < 180 else 1000, 1, 0), tuner=lambda arm: moves if arm != "S" else ())
    X = collect(tmp + "/f"); report(X); v = values(X, "step", "iqr"); got = [math.exp(boot(d)[0]) for _, d in effects(v, blocks_with(v, ("GA", "GT", "LA", "LT")))]
    near(got[0], math.sqrt(8)); near(got[1], math.sqrt(8)); near(got[2], 0.5)
    log = X["X"]["step", 1, "LT"]["log"]
    assert log["moves"] == 2 and log["unsafe"] == 3, log                              # 102 and 104 follow the move at 100, 112 the one at 110; 108 follows nothing
    near(log["cores"], 0.01); near(log["wait_path"], math.log(5) / math.log(250))
    near(log["found"][0], 4); near(log["found"][1], 2)
    write_csv(X, tmp + "/x.csv"); assert len(open(tmp + "/x.csv").readlines()) == 26

with tempfile.TemporaryDirectory() as tmp:  # the follow-up's arms: every rival against LT, without F, R or a map
    late_by = dict(S=60, W=10, GA=40, GC=30, RS=50, SB=5, LT=20)
    campaign(tmp + "/r", tuple(late_by), lambda arm, t, rep: (6 if 60 <= t < 60 + late_by[arm] + rep else 0.5, A, 3600 if 60 <= t < 180 else 1000, 1, 0), tuner=lambda arm: moves if arm not in "SW" else ())
    R = collect(tmp + "/r"); assert not R["notes"], R["notes"]; report(R)
    out = io.StringIO()
    with contextlib.redirect_stdout(out): rivals(R)
    print(out.getvalue()); lines = out.getvalue().splitlines()
    for arm, n in late_by.items():
        if arm != "LT": assert any(f"step   {arm:<4}5 blocks: s over {n - 20:+d} [" in l for l in lines), arm
    assert sum("first half 4.00, second half 2.00" in l for l in lines) == 3

def phase0(root="../runs/phase0"):
    dirs = sorted(glob.glob(root + "/0b-*"))
    if not dirs: return print("skipped the Phase 0 check: unpack results/phase0-runs.tar.gz into runs/")
    for (name, delta, k, smooth), want in zip(RULES, ((0.4, 3.0), (1.8, 15.6))):
        n = 0; fired = [0, 0]
        for d in dirs:
            rows = list(csv.DictReader(open(glob.glob(d + "/bench/*/series.csv")[0])))
            S = [dict(t=float(x["t"]), p99=ms(x["produce_p99_ns"]), n=num(x["produce_samples"]) or 0, got=num(x["produce_msgs_per_sec"]) or 0, sent=num(x["offered_msgs_per_sec"]) or 0) for x in rows if x["phase"] == "measure"]
            I = intervals(S[4:]); n += len(I)
            for i, obj in enumerate((1e9, 11.9)): fired[i] += len(firings(I, delta, k, smooth, obj))
        got = tuple(round(f / n * 120, 1) for f in fired); print(f"{name}: {got} false alarms per 4 min, tuner/trigger.go has {want}")
        assert all(abs(g - w) < 0.15 for g, w in zip(got, want)), (got, want)
phase0()
print("ok")
