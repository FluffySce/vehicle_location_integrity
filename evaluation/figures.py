"""Render Phase 8 figures from the sanitized capture and derived metrics."""
import gzip
import json
from math import cos, radians

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter, ScalarFormatter
from matplotlib.colors import LinearSegmentedColormap
import numpy as np

from analyze import ROOT, CATEGORIES, DETECTORS, METHODS, distance, positions

BG, PANEL = "#0D0D0D", "#191919"
VIOLET, LIME, MUTED = "#8B5CF6", "#BEF264", "#A1A1AA"
AMBER, RED, WHITE = "#FBBF24", "#FB7185", "#F4F4F5"
DETECTOR_COLORS = [MUTED, "#A78BFA", "#C4B5FD", VIOLET, LIME]
POSITION_COLORS = [AMBER, VIOLET, LIME]
TYPES = ["Normal", "Gradual drift", "Spoofing", "Freeze", "Excessive noise", "Dropout"]
plt.rcParams.update({
    "figure.facecolor": BG, "axes.facecolor": PANEL, "savefig.facecolor": BG,
    "text.color": WHITE, "axes.labelcolor": MUTED, "axes.edgecolor": "#35353B",
    "axes.titlecolor": WHITE, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.spines.top": False, "axes.spines.right": False, "font.size": 10,
    "axes.grid": True, "grid.alpha": .2, "grid.color": MUTED, "axes.axisbelow": True,
    "legend.facecolor": PANEL, "legend.edgecolor": "none", "svg.hashsalt": "r3ge-phase8",
})
OUT = ROOT / "figures"


def figure(title, subtitle, *args, **kwargs):
    fig, axes = plt.subplots(*args, layout="constrained", **kwargs)
    fig.suptitle(title + "\n" + subtitle, fontsize=14, fontweight="bold")
    return fig, axes


def save(fig, name):
    for ext in ("png", "svg"):
        path = OUT / f"{name}.{ext}"
        fig.savefig(path, dpi=175,
                    metadata={"Date": None} if ext == "svg" else {})
        if ext == "svg":
            path.write_text("\n".join(line.rstrip() for line in path.read_text().splitlines()) + "\n")
    plt.close(fig)


def grouped(ax, labels, series, colors, width=.15):
    x = np.arange(len(labels))
    for i, (name, values) in enumerate(series.items()):
        ax.bar(x + width * (i - (len(series)-1)/2), values, width, label=name, color=colors[i])
    ax.set_xticks(x, labels)


def detector_charts(metrics):
    detection = metrics["detection"]
    n = metrics["detector_cohort"]
    fig, ax = figure("Detector performance", f"{n:,} identical labeled readings · fixed decision rules", figsize=(9, 4.6))
    grouped(ax, DETECTORS, {k.title() if k != "f1" else "F1": [detection[d][k] for d in DETECTORS]
            for k in ("precision", "recall", "f1")}, [VIOLET, LIME, "#C4B5FD"], .22)
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.set_ylim(0, 1)
    ax.legend(ncol=3, loc="upper center")
    save(fig, "01_detector_comparison")

    fig, ax = figure("Detection by injected anomaly", "Normal bars show false-positive rates", figsize=(10, 5))
    grouped(ax, TYPES, {d: [detection[d]["categories"][k]["flagged"]/detection[d]["categories"][k]["events"]
                            for k in CATEGORIES] for d in DETECTORS}, DETECTOR_COLORS)
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.set_ylim(0, 1.16)
    ax.legend(ncol=5, loc="upper center", fontsize=9)
    save(fig, "02_per_anomaly")

    fig, axes = figure("Detector confusion matrices", f"Counts on the same {n:,} readings", 1, 5, figsize=(11.5, 3.25))
    cmap = LinearSegmentedColormap.from_list("r3ge", [PANEL, "#513A8A", VIOLET])
    for i, (ax, name) in enumerate(zip(axes, DETECTORS)):
        c = detection[name]["confusion"]
        grid = [[c["tn"], c["fp"]], [c["fn"], c["tp"]]]
        ax.imshow(grid, cmap=cmap, vmin=0, vmax=max(d["confusion"]["tn"] for d in detection.values()))
        for (row, col), val in np.ndenumerate(grid):
            ax.text(col, row, f"{val:,}", ha="center", va="center", fontweight="bold",
                    color=WHITE if row == col else AMBER)
        ax.set(title=name, xticks=[0, 1], xticklabels=["Normal", "Alert"])
        ax.set_yticks([0, 1], ["Normal", "Anomaly"] if i == 0 else [])
        ax.set_xlabel("Prediction")
        ax.grid(False)
    axes[0].set_ylabel("Ground truth")
    save(fig, "03_confusion_matrices")


def label_bars(ax, values, labels, ylabel, unit):
    bars = ax.bar(labels, values, color=POSITION_COLORS, width=.55)
    ax.bar_label(bars, labels=[f"{v:.1f}{unit}" for v in values], padding=3, color=WHITE)
    ax.set(ylabel=ylabel, ylim=(0, (max(values) or 1)*1.21))


def localization_charts(metrics, rows):
    loc = metrics["localization"]["overall"]
    aligned = [r for r in rows if len(r["sources"]) == 6 and r["anomaly"] in CATEGORIES]
    fig, ax = figure("Localization error distributions", "Independently available positions · empirical cumulative distribution", figsize=(8, 4.7))
    for idx, (name, color) in enumerate(zip(METHODS, POSITION_COLORS)):
        data = sorted(e for r in aligned if (e := distance(positions(r)[idx], r["truth"])) is not None)
        ax.step(data, np.arange(1, len(data)+1)/len(data), label=f"{name} · {len(data):,}", color=color)
    ax.set(xscale="symlog", xlim=(0, None), xlabel="Geodesic error (m)", ylabel="Share of returned positions")
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.legend(loc="lower right")
    save(fig, "04_error_distributions")

    fig, (left, right) = figure("Localization error and coverage", "Independent cohorts · lower error may reflect withheld positions", 1, 2, figsize=(8.5, 4.2))
    label_bars(left, [loc["independent"][m]["rmse"] for m in METHODS], METHODS, "RMSE (m)", " m")
    label_bars(right, [100*loc["independent"][m]["coverage"] for m in METHODS], METHODS, "Returned positions (%)", "%")
    right.set(ylim=(0, 112), yticks=range(0, 101, 20))
    save(fig, "05_rmse_and_coverage")

    fig, ax = figure("Common-observation localization", f"{loc['common_events']:,} readings with a position from every method", figsize=(7.5, 4.4))
    grouped(ax, ("Median", "RMSE", "p95"), {m: [loc["common"][m][k] for k in ("median", "rmse", "p95")]
            for m in METHODS}, POSITION_COLORS, .22)
    ax.set_ylabel("Geodesic error (m)")
    ax.set_ylim(0, ax.get_ylim()[1]*1.2)
    ax.legend(ncol=3, loc="upper center")
    save(fig, "06_common_localization")


def reliability_charts(metrics, rows):
    r = metrics["recovery"]
    fig, ax = figure("Physics recovery duration", f"{r['completed']} observed reanchors with an observed start · censored runs excluded", figsize=(8, 4.3))
    ax.hist(r["durations_s"], bins=range(0, max(r["durations_s"])+21, 10), color=VIOLET, edgecolor=BG)
    ax.axvline(r["completed_duration_s"]["median"], color=LIME, linestyle="--", label="Median")
    ax.set(xlabel="First recovery state to reanchor (s)", ylabel="Recovery runs")
    ax.legend()
    save(fig, "07_recovery_duration")

    fig, ax = figure("Fusion join wait", "Internal monotonic timing · observed join wait", figsize=(8, 4.3))
    for matched, label, color in ((True, "Matched", LIME), (False, "Degraded", AMBER)):
        data = sorted(r["fusion"]["join_wait_ms"] for r in rows if r["fusion"] and
                      (r["fusion"]["join_status"] == "matched") == matched)
        if data:
            ax.step(data, np.arange(1, len(data)+1)/len(data), color=color, label=f"{label} · {len(data):,}")
    ax.set(xscale="symlog", xlabel="Join wait (ms)", ylabel="Share of outputs")
    ax.xaxis.set_major_formatter(ScalarFormatter())
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.legend(loc="lower right")
    save(fig, "08_fusion_join_latency")


def vehicle_charts(rows):
    start = rows[0]["timestamp"]
    vehicle = min(r["vehicleId"] for r in rows)
    run = [r for r in rows if r["vehicleId"] == vehicle and r["timestamp"] < start+600]
    times = [(r["timestamp"]-start)/60 for r in run]
    fields = (("GPS trust", LIME, lambda r: (r["fusion"] or {}).get("gps_trust_score")),
              ("Fused anomaly", VIOLET, lambda r: (r["fusion"] or {}).get("fused_anomaly_score")),
              ("Physics anomaly", AMBER, lambda r: r["physics"]["anomaly_score"]),
              ("Combined ML anomaly", "#C4B5FD", lambda r: r["ml"]["anomaly_score"]))
    fig, (trust, scores) = figure("GPS trust and anomaly scores over time",
        f"Vehicle {vehicle} · first ten capture minutes · shaded markers show injected anomalies",
        2, 1, sharex=True, figsize=(10, 5.25))
    for i, (label, color, value) in enumerate(fields):
        ax = trust if i == 0 else scores
        ax.plot(times, [value(r) for r in run], color=color, label=label, linewidth=1.35)
    for ax in (trust, scores):
        for x, r in zip(times, run):
            if r["anomaly"] in CATEGORIES[1:]:
                ax.axvline(x, linewidth=1, color=RED, alpha=.18)
        ax.set(ylim=(-.04, 1.18), ylabel="Heuristic score")
        ax.legend(ncol=3, loc="upper right", fontsize=9)
    scores.set_xlabel("Minutes from capture window start")
    save(fig, "09_trust_timeline")

    ref = next(r["truth"] for r in run if r["truth"])
    m_degree = 6371008.8 * radians(1)
    fig, ax = figure("Representative vehicle trajectories",
        f"Vehicle {vehicle} · first ten capture minutes · gaps indicate unavailable positions", figsize=(9.5, 6))
    for i, (label, color, style) in enumerate(zip(("Simulated ground truth", *METHODS),
            (WHITE, *POSITION_COLORS), ("--", ":", "-.", "-"))):
        points = [r["truth"] if i == 0 else positions(r)[i-1] for r in run]
        xy = [((p["lon"]-ref["lon"])*m_degree*cos(radians(ref["lat"])),
               (p["lat"]-ref["lat"])*m_degree) if p else (np.nan, np.nan) for p in points]
        ax.plot(*zip(*xy), label=label, color=color, linestyle=style, linewidth=1.4, marker=".", markersize=3)
    ax.set(xlabel="Local east (m)", ylabel="Local north (m)", aspect="equal")
    ax.legend(loc="best", ncol=2, fontsize=9)
    save(fig, "10_vehicle_trajectories")


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    metrics = json.loads((ROOT/"metrics.json").read_text())
    with gzip.open(ROOT/"dataset.json.gz", "rt") as source:
        rows = json.load(source)["rows"]
    detector_charts(metrics)
    localization_charts(metrics, rows)
    reliability_charts(metrics, rows)
    vehicle_charts(rows)
