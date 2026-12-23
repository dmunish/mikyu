"""One CSV row per completed run of the given campaigns. Usage: python summary.py <campaign>... > ../results/summary.csv"""
import csv, glob, json, os, sys
import pandas as pd

out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow("campaign,run,stage,load,offered_msgs_per_sec,max_flush_wait,max_flush_bytes,schedule,duration,p50_ms,p99_ms,service_p99_ms,delivered,commits_per_sec,broker_cpu_cores".split(","))
for root in sys.argv[1:]:
    for r in sorted(json.load(open(root + "/manifest.json"))["runs"], key=lambda r: r["id"]):
        f = glob.glob(f"{root}/{r['id']}/bench/*/result.json")
        R = json.load(open(f[0])) if f else {}
        if not R.get("complete"):
            continue
        s = pd.read_csv(os.path.dirname(f[0]) + "/series.csv")
        s = s[s.phase == "measure"]
        P = R["metrics"]["producers"]
        flush = R["spec"]["flush"]  # what the run started at; the plan does not know F's setting
        offered = s.offered_msgs_per_sec.mean() if "rate=" in r.get("schedule", "") else r["rate"]
        ms = lambda v: round(v / 1e6, 2)
        out.writerow([os.path.basename(root.rstrip("/")), r["id"], r["stage"], r["load"], r["rate"], flush["max_wait"], flush["max_bytes"], r.get("schedule", ""), r["duration"],
                      ms(P["latency"]["p50_ns"]), ms(P["latency"]["p99_ns"]), ms(P["service"]["p99_ns"]),
                      round(P["throughput_msgs_per_sec"] / offered, 3) if offered else "", round(s.wal_commits_per_sec.mean()), round(R["metrics"]["resources"]["broker"]["cpu_cores_mean"], 2)])
