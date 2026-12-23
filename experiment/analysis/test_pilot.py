"""Checks pilot.py on made-up campaigns whose answers are known. Usage: python test_pilot.py"""
import csv, json, os, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LAG = 0.1  # the measured window starts this long after the series clock

def campaign(root, p99, reps=2, arms=("S", "GA", "F", "R"), skip=(), tuner_error=(), replay_cfg=None):
    """p99(arm, second, rep) gives each second's p99 in ms, or None for a second without calls."""
    runs = []
    for rep in range(1, reps + 1):
        for arm in arms:
            run = dict(id=f"grid-step-{arm}-r{rep:02d}", stage="grid", arm=arm, condition="step", rep=rep, duration="4m0s", disturb_at="1m0s", recover_at="3m0s", rate=1000)
            if arm in ("GA", "LT"): run["targets"] = dict(objective="10ms", commit_target=500)
            runs.append(run)
            if (arm, rep) in skip: continue
            bench = f"{root}/{run['id']}/bench/b"; os.makedirs(bench)
            events = [dict(t=60 + LAG, at="1m0s", key="rate", value="3600"), dict(t=180 + LAG, at="3m0s", key="rate", value="1000")]
            flush = dict(max_wait="2ms", max_bytes=65536)
            json.dump(dict(complete=True, events=events, spec=dict(flush=flush), metrics=dict(producers={}, resources=dict(broker={}))), open(bench + "/result.json", "w"))
            json.dump(dict(tuner_error="exit status 1" if (arm, rep) in tuner_error else ""), open(f"{root}/{run['id']}/driver.json", "w"))
            with open(bench + "/series.csv", "w", newline="") as f:
                w = csv.writer(f)
                w.writerow("t,phase,offered_msgs_per_sec,produce_msgs_per_sec,produce_samples,produce_p50_ns,produce_p99_ns,wal_commits_per_sec,broker_cpu_cores,cfg_max_flush_wait_ns,cfg_max_flush_bytes".split(","))
                for t in range(1, 241):
                    v, load = p99(arm, t, rep), 3600 if 60 < t <= 180 else 1000
                    cfg = replay_cfg if arm == "R" and replay_cfg else 1000000
                    w.writerow([t + LAG, "measure", load, load if v else 0, load // 8 if v else 0, 2e6 if v else "", v * 1e6 if v else "", 500, 0.5, cfg, 65536])
            if arm in ("GA", "LT"):
                with open(f"{root}/{run['id']}/tuner.csv", "w", newline="") as f:
                    csv.writer(f).writerows([["state", "decision", "update_error"], ["adapt", "apply:particle", ""], ["adapt", "hold", ""], ["error", "none", "gone"]])
    json.dump(dict(capacity=4000, runs=runs), open(root + "/manifest.json", "w"))

def report(**kw):
    with tempfile.TemporaryDirectory() as root:
        campaign(root, **kw)
        r = subprocess.run([sys.executable, HERE + "/pilot.py", root], capture_output=True, text=True, encoding="utf-8", env={**os.environ, "PYTHONIOENCODING": "utf-8"})
        assert r.returncode == 0, r.stderr
        return r.stdout

def line(out, *words):
    hits = [l for l in out.splitlines() if all(w in l for w in words)]
    assert hits, f"no line with {words} in:\n{out}"
    return hits[0].split()

# Even seconds are SPREAD higher than odd ones, so the disturbed window's interquartile range is exactly SPREAD.
SPREAD = dict(S=2, F=3, R=7, GA=8)
def clean(arm, t, rep):
    if not 60 < t <= 180: return 5
    if arm == "GA" and t > 160: return 6 + (t % 2 == 0)  # ends within the objective
    return 13 + (0 if t % 2 else SPREAD[arm])

out = report(p99=clean)
assert "no problems" in out and "8 of 8 runs complete" in out, out
s = line(out, "  S ", "120/120")
assert s[2] == "2.00" and s[3] == "4.00" and s[5:7] == ["14.0", "14.0"], s      # IQR, excess over 10 ms, p99, median
assert s[-2:] == ["never", "0"], s                                             # never adapts under load, recovers at once
assert line(out, "  GA ", "100/120")[-2:] == ["100", "0"], out                 # the first good second is 161, 100 s after the edge
assert out.count("PASS") == 2 and "FAIL" not in out, out
assert line(out, "GA's final setting")[-1] == "+1.00" and line(out, "moving and trying")[-1] == "+4.00", out
terms = [float(line(out, w)[-1]) for w in ("final setting", "moving and trying", "watching and feedback", "total")]
assert abs(sum(terms[:3]) - terms[3]) < 0.02, terms

# A load that S nearly carries, and a GA no more jittery than S: both gates close.
out = report(p99=lambda arm, t, rep: 9 + (t % 2 == 0) * 1.5)
assert out.count("FAIL") == 2 and "PASS" not in out, out

# One huge stall lifts S's p99 far over the objective, but the typical second is fine: gate 1 stays closed.
out = report(p99=lambda arm, t, rep: 900 if t == 100 else 9 + (t % 2 == 0) * (5 if arm == "GA" else 0.5))
assert "1. S is over the objective in its median second, in every run: FAIL" in out, out

# Damage is reported: a missing run, a failed tuner, a silent second, and a replay on the wrong setting.
out = report(p99=lambda arm, t, rep: None if arm == "S" and t == 90 else clean(arm, t, rep), skip={("F", 2)}, tuner_error={("GA", 1)}, replay_cfg=2000000)
for want in ("grid-step-F-r02: not completed", "grid-step-GA-r01: not completed", "grid-step-S-r01: 1 disturbed seconds completed no calls", "matched GA's setting in only 0%"):
    assert want in out, (want, out)

# A tuner arm outside the decomposition gets its own checks and row.
out = report(p99=lambda arm, t, rep: clean("S" if arm == "LT" else arm, t, rep), arms=("S", "LT"))
assert "grid-step-LT-r01 made 1 moves" in out and line(out, "  LT ", "120/120")[2] == "2.00", out
print("ok")
