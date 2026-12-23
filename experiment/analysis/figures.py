"""Draws the figures of EXPERIMENT.md §9 as PNG and SVG. Usage: python figures.py <grid campaign> <output dir> [--all] [--map <map campaign>] [--atlas <campaign with 0d runs>]
Without --all it draws the two main figures of each load change: latency over time, and how far each tuner overshoots.
One look throughout: a title, one legend and at most one note. Gray is no tuner, orange is PSO, green is small steps, and the numbers behind each figure are in grid.py's report."""
import argparse, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from grid import *

ORANGE, GREEN, GRAY = "#f47230", "#00b894", "#9c9c9c"
INK, SOFT, RULE, SHADE = "#191919", "#666666", "#e7e7e7", "#efefef"
HUE = dict(GA=ORANGE, GT=ORANGE, GC=ORANGE, LA=GREEN, LT=GREEN)   # every other arm is gray
SHORT = dict(S="No tuner", W="Good fixed setting", F="PSO's final setting, held still", GA="PSO, always on", GC="PSO, single steps", RS="Random search", SB="Safe Bayesian", GT="PSO, only when needed", LA="Small steps, always on", LT="Our tuner: small steps, only when needed")
TUNER = dict(S="No tuner", GA="PSO tuner", LT="Our tuner: small steps, only when needed")
STEPS = {"final setting (F - S)": "PSO's final setting", "trying settings (E - F)": "Trying settings", "switching and backlog (R - E)": "Switching and backlog",
         "trying and switching (R - F)": "Trying and switching"}
plt.rcParams.update({"font.family": ["Segoe UI", "DejaVu Sans"], "font.size": 10, "text.color": INK, "axes.labelcolor": SOFT, "axes.edgecolor": "#c2c2c2", "xtick.color": SOFT, "ytick.color": SOFT,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False, "axes.grid": True, "grid.color": RULE, "grid.linewidth": .8, "xtick.major.size": 0, "ytick.major.size": 0,
                     "xtick.minor.size": 0, "ytick.minor.size": 0, "axes.axisbelow": True, "svg.hashsalt": "mikyu", "legend.frameon": False, "lines.solid_capstyle": "round", "lines.solid_joinstyle": "round"})
plain = lambda v, _=None: f"{v:,.0f}" if abs(v) >= 1 or v == 0 else f"{v:g}"

def finish(fig, out, name, title, keys=(), note=""):  # inches from the top, so that every figure has the same head whatever its height
    w, h = fig.get_size_inches(); fig.text(.16 / w, 1 - .12 / h, title, fontsize=15, fontweight="bold", va="top")
    if keys: fig.legend(handles=list(keys), loc="upper left", bbox_to_anchor=(.17 / w, 1 - .5 / h), ncols=len(keys), borderaxespad=0, borderpad=0, handletextpad=.5, columnspacing=1.6, handlelength=1.3, labelcolor=SOFT)
    if note: fig.text(.16 / w, .1 / h, note, fontsize=9, color=SOFT, va="bottom")
    for ext in ("png", "svg"): fig.savefig(f"{out}/{name}.{ext}", dpi=160, facecolor="white", metadata={"Date": None} if ext == "svg" else None)
    plt.close(fig); print(f"  {out}/{name}.png")

def room(fig, left, bottom, top, right=.25, **more):  # margins in inches
    w, h = fig.get_size_inches(); fig.subplots_adjust(left=left / w, right=1 - right / w, bottom=bottom / h, top=1 - top / h, **more)

def dot(color, label, **more): return Line2D([], [], ls="", marker="o", ms=8, color=color, label=label, **more)

def decomposition(D, out):  # a waterfall from the default to PSO; mean terms, so that the bars add up
    for c in D["conds"]:
        v = values(D, c, "excess", False); B = blocks_with(v, ("S", "F", "R", "GA"))
        if not B: continue
        level = np.mean([v["S", i] for i in B]); bars = [("No tuner", 0, level, GRAY)]
        parts = [(STEPS[t], float(np.mean(d))) for t, d in terms(v, B) if t in STEPS] + [("Running the tuner", float(np.mean([v["GA", i] - v["R", i] for i in B])))]   # GA - R: observing and feedback together
        for t, d in parts: bars.append((t, level, d, "#f9b48f" if d > 0 else "#d4d4d4")); level += d
        every = [v["GA", i] for i in B]; assert math.isclose(level, np.mean(every), abs_tol=1e-6), "the terms do not add up to GA"
        bars.append(("PSO tuner", 0, level, ORANGE)); fig, ax = plt.subplots(figsize=(7.6, 3.4)); room(fig, 1.85, .4, .5, .75)
        num = lambda x: f"{x:,.0f}" if abs(x) >= 10 else f"{x:.1f}" if max(every) >= 10 else f"{x:.2f}"
        span = max(max(a, a + d) for _, a, d, _ in bars)
        for y, (name, a, d, color) in enumerate(bars):
            total = y in (0, len(bars) - 1); ax.barh(y, d, .56, left=a, color=color)
            if y < len(bars) - 1: ax.plot([a + d] * 2, [y - .28, y + 1.28], color="#c2c2c2", lw=.8, zorder=0)
            ax.annotate(num(d) if total else ("+" if d > 0 else "\u2212") + num(abs(d)), (max(a, a + d), y), (6, 0), textcoords="offset points", va="center", fontweight="bold" if total else "normal", color=INK if total or abs(d) > .05 * span else SOFT)
        ax.set_yticks(range(len(bars)), [b[0] for b in bars]); ax.invert_yaxis(); ax.grid(False); ax.set_xticks([]); ax.spines["bottom"].set_visible(False); ax.axvline(0, color="#c2c2c2", lw=1); ax.set_xlim(min(0, *(min(a, a + d) for _, a, d, _ in bars)), span * 1.02)
        for k in (0, -1): ax.get_yticklabels()[k].set(color=INK, fontweight="bold")
        finish(fig, out, f"decomposition-{c}", "Where PSO's latency overshoot comes from", note=f"Mean ms over target, {'steady load' if c == 'steady' else 'load ' + c}, {len(B)} runs ({num(min(every))}\u2013{num(max(every))})")

def designs(D, out):  # every repetition as a dot, the median as a bar with its value
    for c in D["conds"]:
        G = {a: [x["excess"] for (cc, _, aa), x in D["X"].items() if cc == c and aa == a] for a in SHORT}; arms = [a for a in SHORT if G[a]]
        if c == "steady" or len(arms) < 2: continue
        fig, ax = plt.subplots(figsize=(8.6, .46 * len(arms) + 1.5)); room(fig, 3.15, .55, .85, .75); top = max(3000, 1.3 * max(max(G[a]) for a in arms))
        for y, a in enumerate(arms):
            hue, mid = HUE.get(a, GRAY), float(np.median(G[a])); ax.scatter(G[a], [y] * len(G[a]), s=42, color=hue, alpha=.4, lw=0, zorder=3); ax.plot([mid] * 2, [y - .27, y + .27], color=hue, lw=4, zorder=4)
            ax.annotate(f"{mid:,.0f}" if mid >= 10 else f"{mid:.1f}", (1, y), (42, 0), xycoords=("axes fraction", "data"), textcoords="offset points", ha="right", va="center", color=INK, fontweight="bold" if a == "LT" else "normal")
        ax.set_xscale("symlog", linthresh=1, linscale=.6); ax.set_xlim(0, top); ax.set_xticks([0, 1, 10, 100, 1000]); ax.xaxis.set_major_formatter(plain); ax.set_xlabel("Average overshoot, ms"); ax.grid(axis="y", visible=False)
        ax.set_yticks(range(len(arms)), [SHORT[a] for a in arms]); ax.set_ylim(len(arms) - .5, -.5)
        for t, a in zip(ax.get_yticklabels(), arms): t.set(color=INK, fontweight="bold" if a == "LT" else "normal")
        finish(fig, out, f"designs-{c}", "How far each tuner overshoots the latency target", [dot(GRAY, "one run", alpha=.5), Line2D([], [], ls="", marker="|", ms=12, mew=4, color=GRAY, label="median")])

def middle(D, c, a):  # the block whose jitter is the arm's median
    g = sorted((x["iqr"], i) for (cc, i, aa), x in D["X"].items() if cc == c and aa == a); return g[(len(g) - 1) // 2][1] if g else None

def series(D, out):
    for c in D["conds"]:
        arms = [a for a in ("S", "GA", "LT") if middle(D, c, a) is not None]
        if len(arms) < 2: continue
        fig, axes = plt.subplots(2, 1, figsize=(8.6, 5.1), sharex=True, height_ratios=(1.7, 1)); room(fig, .75, .55, 1.1, .95, hspace=.28)
        for a in arms:
            i = middle(D, c, a); S = D["X"][c, i, a]["secs"]; t = [x["t"] for x in S]
            axes[0].plot(t, [x["p99"] for x in S], color=HUE.get(a, GRAY), lw=2); axes[1].step(t, [x["cfg"][0] / 1e6 for x in S], color=HUE.get(a, GRAY), lw=2)
        r = D["G"][c, i, a]["m"]
        for ax, label in zip(axes, ("p99 latency, ms", "Flush wait, ms")):
            ax.set_yscale("log"); ax.grid(axis="x", visible=False); ax.annotate(label, (0, 1), (0, 6), xycoords="axes fraction", textcoords="offset points", color=SOFT)
            if c != "steady": ax.axvspan(secs(r["disturb_at"]), secs(r["recover_at"]), color=SHADE, zorder=0, lw=0)
            lo, hi = ax.get_ylim(); ticks = [10.0 ** k for k in range(-1, 5) if lo <= 10.0 ** k <= hi]
            if len(ticks) < 2: ticks = [k for k in (1, 2, 3, 5, 7, 10, 15, 20, 30, 50) if lo <= k <= hi]
            ax.set_yticks(ticks, [plain(k) for k in ticks]); ax.minorticks_off(); ax.set_ylim(lo, hi * (4 if ax is axes[0] and c != "steady" else 1))   # headroom for the load labels
        axes[0].axhline(D["obj"], color=SOFT, lw=1.5, ls=(0, (4, 3)), zorder=1); axes[0].annotate(f"{D['obj']:.0f} ms target", (1, D["obj"]), (6, 0), xycoords=("axes fraction", "data"), textcoords="offset points", va="center", color=SOFT); axes[1].set_xlabel("Seconds")
        axes[0].set_xlim(0, secs(r["duration"])); cuts = [0, secs(r["disturb_at"]), secs(r["recover_at"]), secs(r["duration"])]
        for k, (a0, a1) in enumerate(zip(cuts, cuts[1:])) if c != "steady" else ():   # each stretch's load, as a share of capacity
            share = np.median([x["sent"] for x in S if a0 < x["t"] <= a1]) if c == "step" or k != 1 else max(x["sent"] for x in S if a0 < x["t"] <= a1)
            axes[0].annotate(("" if c == "step" or k != 1 else "up to ") + f"{share / D['m']['capacity']:.0%} load", ((a0 + a1) / 2, 1), (0, -8), xycoords=("data", "axes fraction"), textcoords="offset points", ha="center", va="top", color=INK if k == 1 else SOFT, fontweight="bold" if k == 1 else "normal")
        keys = [Line2D([], [], color=HUE.get(a, GRAY), lw=3, label=TUNER[a]) for a in arms]
        finish(fig, out, f"series-{c}", "Latency under steady load" if c == "steady" else f"Latency through a load {c}", keys)

def landscape(D, out):  # the settings map, with the settings the median runs visited
    M = D["M"]
    if not M: return print("  no --map: the landscape is not drawn")
    c = "step" if "step" in D["conds"] else D["conds"][0]; rates = sorted(M.cells); arms = [a for a in ("GA", "LT") if middle(D, c, a) is not None]; obj = D["obj"]
    fig, axes = plt.subplots(1, len(rates), figsize=(4.4 * len(rates) + .4, 4.5), squeeze=False); room(fig, .8, .85, 1.1, wspace=.1)
    p99 = lambda cell: float(np.median(cell["all"][~np.isnan(cell["all"])] if cell["collapses"] else cell["steady"])); tone = lambda v: "#f5f5f5" if v <= obj else "#cfcfcf" if v <= 10 * obj else "#7d7d7d"
    def edges(v): return [v[0] / math.sqrt(v[1] / v[0])] + [math.sqrt(a * b) for a, b in zip(v, v[1:])] + [v[-1] * math.sqrt(v[-1] / v[-2])] if len(v) > 1 else [v[0] / 2, v[0] * 2]
    for ax, rate in zip(axes[0], rates):
        cells = M.cells[rate]; ws, bs = (sorted({k["cfg"][n] for k in cells}) for n in (0, 1)); X, Y = edges(ws), edges(bs); X[0], X[-1] = min(X[0], SPACE[0][0] / 1.1), max(X[-1], SPACE[0][1] * 1.1)
        for k in cells: x, y = ws.index(k["cfg"][0]), bs.index(k["cfg"][1]); ax.add_patch(plt.Rectangle((X[x], Y[y]), X[x + 1] - X[x], Y[y + 1] - Y[y], fc=tone(p99(k)), ec="white", lw=2))
        high = rate == rates[-1] and len(rates) > 1
        for a in arms:
            S = D["X"][c, middle(D, c, a), a]["secs"]; S = [x for x in S if (x["sent"] > 1.5 * S[5]["sent"]) == high]; spent = {k: sum(x["cfg"] == k for x in S) for k in {x["cfg"] for x in S}}
            ax.scatter([k[0] for k in spent], [k[1] for k in spent], s=[25 + 5 * n for n in spent.values()], color=HUE[a], ec="white", lw=1.2, zorder=3)
        ax.set_xscale("log"); ax.set_yscale("log"); ax.grid(False); ax.set_xlim(X[0], X[-1]); ax.set_ylim(Y[0], Y[-1]); ax.spines["bottom"].set_visible(False); ax.minorticks_off(); ax.set_xlabel("Flush wait, ms")
        shown = [w for w in ws if w / 1e6 not in (14, 28)]; ax.set_xticks(shown, [f"{w / 1e6:g}" for w in shown]); ax.set_yticks(bs, [f"{b / 1024:g}" for b in bs] if ax is axes[0, 0] else [""] * len(bs))
        if len(rates) > 1: ax.set_title("Heavy load" if high else "Light load", loc="left", fontsize=11, color=INK)
    axes[0, 0].set_ylabel("Flush size, KiB")
    finish(fig, out, "landscape", "Which settings each tuner tried", [dot(HUE[a], {"GA": "PSO tuner", "LT": "Our tuner"}[a]) for a in arms] + [Patch(fc=f, ec="#c2c2c2", lw=.6, label=l) for f, l in (("#f5f5f5", "within target"), ("#cfcfcf", "over target"), ("#7d7d7d", "over 10\u00d7 target"))], "Bigger dot, more time")

def atlas(root, out):  # what one switch costs: mean p99 of the 10 s after it, over the new setting's own level
    G = {}
    for r in load(root)[1]:
        m = r["m"]
        if m["stage"] != "0d" or "age=" in m["from"]: continue
        at = secs(m["switch_at"]); S = [(float(x["t"]), ms(x["produce_p99_ns"])) for x in r["rows"] if x["phase"] == "measure" and num(x["produce_p99_ns"])]
        ev = r["R"]["events"][0]["t"] if r["R"].get("events") else at
        G.setdefault((m["from"], m["to"]), {}).setdefault(m["load"], []).append((np.mean([p for t, p in S if ev <= t < ev + 10]), np.median([p for t, p in S if t >= at + 15])))
    if not G: return print("  no 0d runs: the atlas is not drawn")
    loads = sorted({l for v in G.values() for l in v}); cost = {(k, l): None if np.median([b for _, b in g]) > 100 else float(np.median([a - b for a, b in g])) for k, v in G.items() for l, g in v.items()}   # None: the new setting never settles
    top = lambda k: cost.get((k, loads[-1]), 0); keys = sorted(G, key=lambda k: (top(k) is None, -(top(k) or 0))); right = 5000; hues = dict(zip(loads, (GRAY, INK) if len(loads) == 2 else [GRAY] * len(loads)))
    fig, ax = plt.subplots(figsize=(8, .34 * len(keys) + 1.6)); room(fig, 2.75, .55, .85)
    for y, k in enumerate(keys):
        for l in loads:
            v = cost.get((k, l), 0)
            if v is None: ax.plot(right, y, marker="x", ms=8, mew=2.2, color=hues[l], clip_on=False)
            elif (k, l) in cost: ax.plot(v, y, marker="o", ms=9, color=hues[l], mec="white", mew=1.2, zorder=3)
    name = lambda s: "{} ms / {} KiB".format(f"{secs(s.split('/')[0]) * 1e3:g}", s.split("/")[1].rstrip("K"))
    ax.set_xscale("symlog", linthresh=1, linscale=.8); ax.set_xlim(-3, right); ax.set_xticks([-1, 0, 1, 10, 100, 1000], ["\u22121", "0", "1", "10", "100", "1,000"]); ax.axvline(0, color="#c2c2c2", lw=1, zorder=1)
    ax.set_ylim(len(keys) - .5, -.5); ax.set_yticks(range(len(keys)), [f"{name(a)}  \u2192  {name(b)}" for a, b in keys], fontsize=9); ax.grid(axis="y", visible=False); ax.set_xlabel("Extra p99 in the 10 s after the switch, ms")
    finish(fig, out, "atlas", "What one switch costs", [dot(hues[l], f"{l:.0%} load") for l in loads] + [Line2D([], [], ls="", marker="x", ms=8, mew=2.2, color=SOFT, label="never settles")])

if __name__ == "__main__":
    p = argparse.ArgumentParser(); p.add_argument("grid"); p.add_argument("out"); p.add_argument("--all", action="store_true"); p.add_argument("--map"); p.add_argument("--atlas")
    a = p.parse_args(); os.makedirs(a.out, exist_ok=True); D = collect(a.grid, a.map)
    main = D if a.all else {**D, "conds": [c for c in D["conds"] if c != "steady"]}; series(main, a.out); designs(main, a.out)
    if a.all: decomposition(D, a.out); landscape(D, a.out)
    if a.all and a.atlas: atlas(a.atlas, a.out)
