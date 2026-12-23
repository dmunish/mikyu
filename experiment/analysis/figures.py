"""Draws the figures of EXPERIMENT.md §9 as PNG and SVG. Usage: python figures.py <grid campaign> <output dir> [--map <map campaign>] [--atlas <campaign with 0d runs>]"""
import argparse, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap, LogNorm
from grid import *

BLUE, ORANGE, AQUA, RED = "#257de0", "#f47230", "#00b894", "#dc3c3d"
INK, SOFT, RULE = "#191919", "#666666", "#e4e4e4"
RAMP = LinearSegmentedColormap.from_list("blue", ["#cce3fd", "#6aabf1", "#257de0", "#0e3d7e"])
HUE = dict(S=BLUE, GA=ORANGE, LT=AQUA)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "text.color": INK, "axes.labelcolor": SOFT, "axes.edgecolor": RULE, "xtick.color": SOFT, "ytick.color": SOFT,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 10, "axes.titlelocation": "left", "axes.grid": True, "grid.color": RULE, "grid.linewidth": .8,
                     "axes.axisbelow": True, "svg.hashsalt": "mikyu", "legend.frameon": False})
STEPS = {"observing (N - S)": "observing", "final setting (F - S)": "its final\nsetting", "trying settings (E - F)": "trying\nsettings", "switching and backlog (R - E)": "switching,\nbacklog",
         "trying and switching (R - F)": "trying and\nswitching", "feedback (GA - R - (N - S))": "feedback", "observing and feedback (GA - R)": "observing and\nfeedback"}

def save(fig, out, name):
    for ext in ("png", "svg"): fig.savefig(f"{out}/{name}.{ext}", dpi=160, bbox_inches="tight", facecolor="white", metadata={"Date": None} if ext == "svg" else None)
    plt.close(fig); print(f"  {out}/{name}.png")

def decomposition(D, out):  # a waterfall from the default to GA; mean terms, so that the bars add up
    for c in D["conds"]:
        fig, axes = plt.subplots(2, 2, figsize=(11, 7.2), constrained_layout=True); drawn = False
        for row, only in enumerate((False, True)):
            for col, (key, name) in enumerate(METRICS):
                ax = axes[row, col]; v = values(D, c, key, only); B = [i for i in blocks_with(v, ("S", "F", "R", "GA"))]
                if not B: continue
                drawn = True; T = terms(v, B)[:-1]
                level = np.mean([v["S", i] for i in B]); names, x = ["default"], 0
                ax.bar(0, level, .62, color=SOFT); marks = [(0, level, f"{level:.2f}")]
                span = [0, level]
                for t, d in T:
                    d = float(np.mean(d)); x += 1; names.append(STEPS[t])
                    ax.bar(x, d, .62, bottom=level, color=ORANGE if d > 0 else BLUE); ax.plot([x - .69, x + .31], [level, level], color=SOFT, lw=.8)
                    marks.append((x, max(level, level + d), f"{d:+.2f}")); level += d; span.append(level)
                assert math.isclose(level, np.mean([v["GA", i] for i in B]), abs_tol=1e-6), "the terms do not add up to GA"
                x += 1; names.append("always-on\nPSO"); ax.bar(x, level, .62, color=SOFT); marks.append((x, level, f"{level:.2f}"))
                for xx, y, text in marks: ax.annotate(text, (xx, y), (0, 3), textcoords="offset points", ha="center", fontsize=8.5)
                ax.set_xticks(range(len(names)), names, fontsize=8); ax.grid(axis="x", visible=False); ax.set_ylim(min(0, min(span)) * 1.1, max(span) * 1.14 or 1)
                ax.set_ylabel("ms"); ax.set_title(f"{name}, {'overloaded seconds left out' if only else 'all seconds'}"); ax.axhline(0, color=SOFT, lw=.8)
        if not drawn: plt.close(fig); continue
        fig.suptitle(f"What the always-on tuner's latency jitter is made of: {c} load, mean over {len(B)} repetitions (orange adds, blue removes; scales differ)", x=0.01, ha="left", fontsize=11)
        save(fig, out, f"decomposition-{c}")

def designs(D, out):  # one point per arm: filled = triggered, circle = small steps
    for c in D["conds"]:
        if c == "steady": continue
        fig, ax = plt.subplots(figsize=(7.6, 4.8), constrained_layout=True); limit = 120; seen = 0; notes = []
        for a in ("S", "GA", "GT", "LA", "LT"):
            g = [x for (cc, _, aa), x in D["X"].items() if cc == c and aa == a]
            if not g: continue
            seen += 1; up = [limit * 1.08 if x["up"] is None else x["up"] for x in g]; (x, x0, x1), (y, y0, y1) = boot(up), boot([k["iqr"] for k in g])
            ax.plot([x0, x1], [y, y], color=BLUE, lw=1.2, alpha=.6); ax.plot([x, x], [y0, y1], color=BLUE, lw=1.2, alpha=.6)
            ax.plot(x, y, {"S": "D", "GA": "s", "GT": "s"}.get(a, "o"), ms=9, color=BLUE if a in ("GT", "LT") else "white", mec=BLUE, mew=1.8)
            notes.append((x, y, NAME[a]))
        if seen < 2: plt.close(fig); continue
        ax.set_yscale("log"); lo, hi = ax.get_ylim(); ax.set_ylim(lo / 1.3, hi * 1.3); gap = (hi * 1.69 / lo) ** .05; last = {}
        for x, y, text in sorted(notes, key=lambda k: k[1]):  # labels climb until they clear the one below
            right = x > limit * .6; at = max(y, last.get(right, 0) * gap); last[right] = at
            ax.annotate(text, (x, y), (x + (-7 if right else 4), at), ha="right" if right else "left", va="center")
        ax.set_xlim(-4, limit * 1.14); ax.set_xticks([0, 30, 60, 90, limit * 1.08], ["0", "30", "60", "90", "never"])
        ax.set_xlabel("seconds after the load change until p99 stays within the objective"); ax.set_ylabel("IQR of per-second p99, ms (log scale)")
        ax.set_title(f"Jitter against time to adapt, {c} load: median and 95 % interval\nfilled = triggered, open = always on; square = global search, circle = small steps"); save(fig, out, f"designs-{c}")

def middle(D, c, a):  # the block whose jitter is the arm's median
    g = sorted((x["iqr"], i) for (cc, i, aa), x in D["X"].items() if cc == c and aa == a); return g[(len(g) - 1) // 2][1] if g else None

def series(D, out):
    for c in D["conds"]:
        arms = [a for a in HUE if middle(D, c, a) is not None]
        if len(arms) < 2: continue
        fig, axes = plt.subplots(4, 1, figsize=(10, 8.4), sharex=True, constrained_layout=True)
        for a in arms:
            i = middle(D, c, a); S = D["X"][c, i, a]["secs"]; t = [x["t"] for x in S]
            for ax, f in zip(axes, (lambda x: x["p99"], lambda x: x["cfg"][0] / 1e6, lambda x: x["cfg"][1] / 1024, lambda x: x["got"] / 1e3)): ax.plot(t, [f(x) for x in S], color=HUE[a], lw=1.6, label=f"{NAME[a]} (repetition {i})")
        r = D["G"][c, i, a]["m"]
        for ax, title in zip(axes, ("p99 per second, ms (log scale)", "max flush wait, ms (log scale)", "max flush bytes, KiB (log scale)", "delivered, thousand messages per second")):
            ax.set_title(title)
            if c != "steady": ax.axvspan(secs(r["disturb_at"]), secs(r["recover_at"]), color="#f3f3f3", zorder=0)
        for ax in axes[:3]: ax.set_yscale("log"); ax.yaxis.set_major_formatter(lambda v, _: f"{v:g}")
        axes[0].axhline(D["obj"], color=SOFT, lw=1.5, ls=(0, (4, 3))); axes[0].annotate(f"objective {D['obj']:.1f} ms", (0, D["obj"]), (2, 4), textcoords="offset points", fontsize=8, color=SOFT)
        axes[3].set_ylim(0); axes[3].set_xlabel("seconds" + ("" if c == "steady" else "; the shaded part is the disturbance")); axes[0].set_xlim(0, secs(r["duration"]))
        fig.legend(*axes[0].get_legend_handles_labels(), loc="outside upper left", ncols=len(arms)); save(fig, out, f"series-{c}")

def landscape(D, out):  # the settings map, with the paths of the median runs over the disturbed window
    M = D["M"]
    if not M: return print("  no --map: the landscape is not drawn")
    c = "step" if "step" in D["conds"] else D["conds"][0]; rates = sorted(M.cells); arms = [a for a in ("GA", "LT") if middle(D, c, a) is not None]
    fig, axes = plt.subplots(2, len(rates), figsize=(5.6 * len(rates), 8.4), constrained_layout=True, squeeze=False)
    p99 = lambda cell: float(np.median(cell["all"][~np.isnan(cell["all"])] if cell["collapses"] else cell["steady"]))
    def edges(v): return [v[0] / math.sqrt(v[1] / v[0])] + [math.sqrt(a * b) for a, b in zip(v, v[1:])] + [v[-1] * math.sqrt(v[-1] / v[-2])] if len(v) > 1 else [v[0] / 2, v[0] * 2]
    for row, (f, name) in enumerate(((p99, "median per-second p99, ms"), (lambda k: max(k["commits"], 1), "disk commits per second"))):
        every = [f(k) for r in rates for k in M.cells[r]]; norm = LogNorm(min(every), max(max(every), min(every) * 1.01))
        for ax, rate in zip(axes[row], rates):
            cells = M.cells[rate]; ws, bs = (sorted({k["cfg"][n] for k in cells}) for n in (0, 1)); X, Y = [e / 1e6 for e in edges(ws)], [e / 1024 for e in edges(bs)]
            X[0], X[-1] = min(X[0], SPACE[0][0] / 1e6 / 1.1), max(X[-1], SPACE[0][1] / 1e6 * 1.1); Z = np.full((len(bs), len(ws)), np.nan)
            for k in cells: Z[bs.index(k["cfg"][1]), ws.index(k["cfg"][0])] = f(k)
            mesh = ax.pcolormesh(X, Y, Z, cmap=RAMP, norm=norm, edgecolors="white", linewidth=1.5)
            for k in cells:
                x, y = ws.index(k["cfg"][0]), bs.index(k["cfg"][1])
                if k["collapses"]: ax.add_patch(plt.Rectangle((X[x], Y[y]), X[x + 1] - X[x], Y[y + 1] - Y[y], fill=False, hatch="///", ec="white", lw=0))
            high = rate == rates[-1] and len(rates) > 1
            for a in arms if row == 0 else ():
                S = D["X"][c, middle(D, c, a), a]["secs"]; S = [x for x in S if (x["sent"] > 1.5 * S[5]["sent"]) == high]
                spent = {k: sum(x["cfg"] == k for x in S) for k in {x["cfg"] for x in S}}
                if spent: ax.scatter([k[0] / 1e6 for k in spent], [k[1] / 1024 for k in spent], s=[25 + 6 * n for n in spent.values()], color=HUE[a], ec="white", lw=1.2, label=NAME[a], zorder=3)
            ax.set_xscale("log"); ax.set_yscale("log"); ax.grid(False); ax.set_xlim(.17, 90); ax.set_ylim(Y[0], Y[-1]); ax.set_title(f"{rate:,} messages/s: {name}")
            ax.set_xticks([w / 1e6 for w in ws], [f"{w / 1e6:g}" for w in ws]); ax.set_yticks([b / 1024 for b in bs], [f"{b / 1024:g}" for b in bs]); ax.minorticks_off()
        axes[row, 0].set_ylabel("max flush bytes, KiB"); fig.colorbar(mesh, ax=axes[row].tolist(), format=lambda v, _: f"{v:g}")
    for ax in axes[1]: ax.set_xlabel("max flush wait, ms")
    if arms: fig.legend(*axes[0, 0].get_legend_handles_labels(), loc="outside lower left", ncols=2, markerscale=.7)
    fig.suptitle("Each setting held still, with the settings the median runs visited (bigger dot = more seconds; hatched = cannot keep up)", x=.01, ha="left", fontsize=10)
    save(fig, out, "landscape")

def atlas(root, out):  # what one switch costs: mean p99 of the 10 s after it, over the new setting's own level
    G = {}
    for r in load(root)[1]:
        m = r["m"]
        if m["stage"] != "0d" or "age=" in m["from"]: continue
        at = secs(m["switch_at"]); S = [(float(x["t"]), ms(x["produce_p99_ns"])) for x in r["rows"] if x["phase"] == "measure" and num(x["produce_p99_ns"])]
        ev = r["R"]["events"][0]["t"] if r["R"].get("events") else at
        G.setdefault((m["from"], m["to"]), {}).setdefault(m["load"], []).append((np.mean([p for t, p in S if ev <= t < ev + 10]), np.median([p for t, p in S if t >= at + 15])))
    if not G: return print("  no 0d runs: the atlas is not drawn")
    loads = sorted({l for v in G.values() for l in v}); keys = sorted(G, key=lambda k: np.median([a - b for a, b in G[k].get(loads[-1], [(0, 0)])])); fig, ax = plt.subplots(figsize=(6.4, .36 * len(keys) + 1.4), constrained_layout=True)
    for x, l in enumerate(loads):
        for y, k in enumerate(keys):
            if l not in G[k]: continue
            v = float(np.median([a - b for a, b in G[k][l]])); lost = np.median([b for _, b in G[k][l]]) > 100; s = 0.0 if lost else min(abs(v) / 10, 1.0); hot = LinearSegmentedColormap.from_list("d", ["#efefef", RED if v > 0 else BLUE])
            ax.add_patch(plt.Rectangle((x - .49, y - .46), .98, .92, color=hot(s), lw=0)); ax.text(x, y, "cannot keep up" if lost else f"{v:+.1f}", ha="center", va="center", fontsize=8, color="white" if s > .7 else INK)
    ax.set_xlim(-.5, len(loads) - .5); ax.set_ylim(-.5, len(keys) - .5); ax.grid(False); ax.set_xticks(range(len(loads)), [f"{l:g} of capacity" for l in loads]); ax.set_yticks(range(len(keys)), [f"{a} → {b}" for a, b in keys], fontsize=8)
    ax.tick_params(length=0); ax.set_title("Extra p99 in the 10 s after one switch, ms\n(over the new setting's settled level; color saturates at 10 ms)"); save(fig, out, "atlas")

if __name__ == "__main__":
    p = argparse.ArgumentParser(); p.add_argument("grid"); p.add_argument("out"); p.add_argument("--map"); p.add_argument("--atlas")
    a = p.parse_args(); os.makedirs(a.out, exist_ok=True); D = collect(a.grid, a.map)
    decomposition(D, a.out); designs(D, a.out); series(D, a.out); landscape(D, a.out)
    if a.atlas: atlas(a.atlas, a.out)
