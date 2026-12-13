#!/usr/bin/env python3
"""Turns the v1.0 benchmark CSVs into the charts in docs/img/ and the tables in docs/BENCHMARKS.md.

Inputs:
  --results DIR   a bench-results/v1.0-* directory from scripts/bench-all.ps1, holding
                  throughput.csv, sync.csv, bloom.csv and compaction.csv (any may be missing)
  --redis DIR     a bench-results/redis-* directory from scripts/bench-redis.sh; repeat the flag (or
                  let the shell expand a glob). Runs with the same settings are combined by median;
                  each distinct setting gets its own chart, redis-<fsync>-P<pipeline>.png

Every configuration ran several times; each chart and table shows the median of those runs. Each chart
is drawn twice, for light and dark page themes (NAME.png and NAME-dark.png), so the README can pick one
with <picture>. Colours follow the store, the same in every chart.

Needs Python 3.10+ with pandas and matplotlib (pip install pandas matplotlib).

  python scripts/plot_bench.py --results bench-results/v1.0-20261213-130000 \
      --redis bench-results/redis-everysec-P16-20261213T150000Z --out docs/img --tables tables.md
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

# Store identity -> categorical slot, fixed for every chart (validated with the dataviz palette checker:
# adjacent CVD separation >= 11 in both modes). Light-mode slots 2-4 are under 3:1 contrast against white,
# so every bar and line carries a visible label and every chart has a table in BENCHMARKS.md.
STORES = ["lsm", "rocks", "bitcask", "map"]
NAMES = {"lsm": "LSM-KV", "rocks": "RocksDB", "bitcask": "Bitcask", "map": "In-memory map",
         "redis": "Redis", "lsmkv": "LSM-KV"}
THEMES = {
    "light": {
        "surface": "#ffffff", "text": "#191919", "muted": "#666666", "grid": "#e7e7e7", "axis": "#c2c2c2",
        "series": {"lsm": "#257de0", "rocks": "#f47230", "bitcask": "#00b894", "map": "#f2a600",
                   "redis": "#ee7fac"},
    },
    "dark": {
        "surface": "#191919", "text": "#efefef", "muted": "#9c9c9c", "grid": "#303030", "axis": "#474747",
        "series": {"lsm": "#338ced", "rocks": "#e76624", "bitcask": "#00a888", "map": "#d28e05",
                   "redis": "#e24d8b"},
    },
}
CONFIG_COLUMNS = ["store", "workload", "sync", "threads", "num", "value_size", "bloom_bits", "cache_mb",
                  "block_size", "restart_interval", "compaction"]
WORKLOADS = {
    "fillseq": "fillseq: puts in key order",
    "fillrandom": "fillrandom: puts in random order",
    "overwrite": "overwrite: puts of existing keys",
    "readrandom": "readrandom: gets of existing keys",
    "readmissing": "readmissing: gets of absent keys",
    "readhot": "readhot: 90% of gets, 1% of keys",
    "scan100": "scan100: 100-entry range scans",
    "mixed90": "mixed90: 90% gets, 10% puts",
    "mixed50": "mixed50: 50% gets, 50% puts",
}


def rate(v: float) -> str:
    """Formats an operations-per-second figure compactly: 1.18M, 190k, 2.2k, 950."""
    if v >= 1e6:
        return f"{v / 1e6:.2f}M"
    if v >= 1e4:
        return f"{v / 1e3:.0f}k"
    if v >= 1e3:
        return f"{v / 1e3:.1f}k"
    return f"{v:.0f}"


def micros(v: float) -> str:
    if v >= 1000:
        return f"{v / 1000:.1f} ms"
    if v >= 10:
        return f"{v:.0f} µs"
    return f"{v:.1f} µs"


def medians(df: pd.DataFrame) -> pd.DataFrame:
    """One row per configuration: the median of every measured column, plus the run count."""
    keys = [c for c in CONFIG_COLUMNS if c in df.columns]
    df = df.copy()
    df["compaction"] = df["compaction"].fillna("") if "compaction" in df.columns else ""
    numeric = [c for c in df.columns if c not in keys and c != "timestamp" and pd.api.types.is_numeric_dtype(df[c])]
    grouped = df.groupby(keys, dropna=False)
    out = grouped[numeric].median().reset_index()
    out["runs"] = grouped.size().values
    return out


def load(results: Path | None, name: str) -> pd.DataFrame | None:
    if results is None or not (results / f"{name}.csv").exists():
        return None
    return medians(pd.read_csv(results / f"{name}.csv"))


def style(theme: dict) -> None:
    plt.rcParams.update({
        "font.family": ["Segoe UI", "DejaVu Sans"],
        "font.size": 10,
        "figure.facecolor": theme["surface"],
        "axes.facecolor": theme["surface"],
        "axes.edgecolor": theme["axis"],
        "axes.labelcolor": theme["muted"],
        "axes.titlecolor": theme["text"],
        "axes.titlesize": 10.5,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "xtick.color": theme["muted"],
        "ytick.color": theme["muted"],
        "text.color": theme["text"],
        "axes.spines.top": False,
        "axes.spines.right": False,
        "savefig.facecolor": theme["surface"],
    })


def grid_on(ax, axis: str, theme: dict) -> None:
    """A recessive, solid hairline grid along the value axis only."""
    ax.set_axisbelow(True)
    ax.grid(axis=axis, color=theme["grid"], linewidth=0.8, linestyle="-")
    ax.tick_params(length=0)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(theme["axis"])


def header(fig, title: str, subtitle: str, theme: dict, legend: bool = True) -> float:
    """Draws the title, subtitle and room for a legend row; returns the top of the plotting area as a
    figure fraction. Offsets are in inches, so short and tall figures get the same spacing."""
    h = fig.get_size_inches()[1]
    fig.text(0.01, 1 - 0.12 / h, title, ha="left", va="top", fontsize=13, fontweight="bold", color=theme["text"])
    fig.text(0.01, 1 - 0.42 / h, subtitle, ha="left", va="top", fontsize=9.5, color=theme["muted"])
    return 1 - (1.0 if legend else 0.72) / h


def legend_y(fig) -> float:
    return 1 - 0.66 / fig.get_size_inches()[1]


def hbars(ax, labels: list[str], values: list[float], colors: list[str], theme: dict, fmt=rate) -> None:
    """Horizontal bars, first label on top, each with its value at the bar end."""
    y = list(range(len(labels)))[::-1]
    # A surface-coloured edge leaves a 2px gap between neighbouring bars instead of a border.
    ax.barh(y, values, height=0.72, color=colors, edgecolor=theme["surface"], linewidth=2)
    ax.set_yticks(y, labels)
    top = max(values) if values else 1
    for yi, v in zip(y, values):
        ax.text(v + top * 0.015, yi, fmt(v), va="center", ha="left", fontsize=9, color=theme["text"])
    ax.set_xlim(0, top * 1.2)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: rate(v) if v else "0"))
    grid_on(ax, "x", theme)
    ax.spines["left"].set_visible(False)


def save(fig, out: Path, name: str, mode: str) -> Path:
    path = out / (f"{name}.png" if mode == "light" else f"{name}-dark.png")
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def config_note(df: pd.DataFrame) -> str:
    num = int(df["num"].iloc[0])
    runs = int(df["runs"].min())
    keys = f"{num / 1e6:g}M" if num >= 1e6 else f"{num / 1e3:g}k"
    return f"{keys} keys, {int(df['value_size'].iloc[0])}-byte values, median of {runs} run{'s' if runs > 1 else ''}"


def chart_throughput(df, out, mode):
    theme = THEMES[mode]
    style(theme)
    d = df[df["threads"] == 1]
    stores = [s for s in STORES if s in set(d["store"])]
    workloads = [w for w in WORKLOADS if w in set(d["workload"])]
    cols = 3
    rows = -(-len(workloads) // cols)
    fig, axes = plt.subplots(rows, cols, figsize=(11, 2.0 * rows + 1.3), squeeze=False)
    for ax, w in zip(axes.flat, workloads):
        sub = d[d["workload"] == w].set_index("store")
        present = [s for s in stores if s in sub.index]
        hbars(ax, [NAMES[s] for s in present], [sub.loc[s, "ops_per_sec"] for s in present],
              [theme["series"][s] for s in present], theme)
        ax.set_title(WORKLOADS[w], pad=6)
    for ax in list(axes.flat)[len(workloads):]:
        ax.set_visible(False)
    top = header(fig, "Operations per second by workload, one thread",
                 f"{config_note(d)}, no fsync. Bitcask has no key order, so it can't scan.", theme, legend=False)
    fig.tight_layout(rect=(0, 0, 1, top), h_pad=1.6, w_pad=2.0)
    return save(fig, out, "throughput", mode)


def end_labels(ax, xs, series: dict, theme: dict, fmt=rate) -> None:
    """Labels each line at its right end with its name and last value, nudged apart if they collide."""
    ends = sorted(((vals[-1], name) for name, vals in series.items()), key=lambda t: t[0])
    lo, hi = ax.get_ylim()
    min_gap = (hi - lo) * 0.075
    placed = []
    for v, name in ends:
        y = v if not placed or v - placed[-1] >= min_gap else placed[-1] + min_gap
        placed.append(y)
        ax.annotate(f"{NAMES[name]} {fmt(v)}", xy=(xs[-1], v), xytext=(xs[-1] + 0.25, y), va="center",
                    fontsize=9, color=theme["text"], annotation_clip=False)


def lines_panel(ax, sub, stores, theme, metric="ops_per_sec"):
    threads = sorted(set(sub["threads"]))
    series = {}
    for s in stores:
        rows = sub[sub["store"] == s].set_index("threads")
        if rows.empty:
            continue
        vals = [rows.loc[t, metric] for t in threads]
        series[s] = vals
        ax.plot(threads, vals, color=theme["series"][s], linewidth=2, marker="o", markersize=8,
                markeredgecolor=theme["surface"], markeredgewidth=2)
    ax.set_xticks(threads, [str(t) for t in threads])
    ax.set_xlabel("threads")
    ax.set_ylim(0, max(max(v) for v in series.values()) * 1.12)
    ax.set_xlim(threads[0] - 0.4, threads[-1] + 0.4)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: rate(v) if v else "0"))
    grid_on(ax, "y", theme)
    end_labels(ax, threads, series, theme)


def chart_scaling(df, out, mode):
    theme = THEMES[mode]
    style(theme)
    stores = [s for s in ["lsm", "rocks", "bitcask"] if s in set(df["store"])]
    workloads = [w for w in ["fillrandom", "readrandom", "mixed90"] if w in set(df["workload"])]
    fig, axes = plt.subplots(1, len(workloads), figsize=(11, 4.2), squeeze=False)
    for ax, w in zip(axes.flat, workloads):
        lines_panel(ax, df[df["workload"] == w], stores, theme)
        ax.set_title(WORKLOADS[w], pad=6)
    top = header(fig, "Throughput as threads are added",
                 f"{config_note(df)}, no fsync. Operations per second; the in-memory map is left out of this chart.",
                 theme, legend=False)
    fig.tight_layout(rect=(0, 0, 0.97, top), w_pad=6.0)
    return save(fig, out, "scaling", mode)


def chart_latency(df, out, mode):
    theme = THEMES[mode]
    style(theme)
    d = df[df["threads"] == 1]
    stores = [s for s in STORES if s in set(d["store"])]
    workloads = [w for w in ["fillrandom", "readrandom", "overwrite"] if w in set(d["workload"])]
    marks = [("p50_us", "o", "p50"), ("p99_us", "s", "p99"), ("p999_us", "D", "p99.9")]
    fig, axes = plt.subplots(1, len(workloads), figsize=(11, 3.6), squeeze=False, sharey=True)
    for ax, w in zip(axes.flat, workloads):
        sub = d[d["workload"] == w].set_index("store")
        present = [s for s in stores if s in sub.index]
        ys = list(range(len(present)))[::-1]
        for y, s in zip(ys, present):
            vals = [sub.loc[s, c] for c, _, _ in marks]
            color = theme["series"][s]
            ax.plot(vals, [y] * 3, color=color, linewidth=2, zorder=2)
            for v, (_, m, _) in zip(vals, marks):
                ax.plot([v], [y], marker=m, markersize=8, color=color, markeredgecolor=theme["surface"],
                        markeredgewidth=2, linestyle="", zorder=3)
            ax.annotate(micros(vals[-1]), xy=(vals[-1], y), xytext=(7, 0), textcoords="offset points",
                        va="center", fontsize=8.5, color=theme["text"])
        ax.set_xscale("log")
        ax.set_yticks(ys, [NAMES[s] for s in present])
        ax.set_ylim(-0.6, len(present) - 0.4)
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: micros(v)))
        ax.set_xlabel("latency per operation (log scale)")
        grid_on(ax, "x", theme)
        ax.spines["left"].set_visible(False)
        ax.set_title(WORKLOADS[w], pad=6)
        lo, hi = ax.get_xlim()
        ax.set_xlim(lo, hi * 4)
    handles = [Line2D([], [], marker=m, linestyle="", markersize=7, color=theme["muted"]) for _, m, _ in marks]
    fig.legend(handles, [label for _, _, label in marks], loc="upper left", bbox_to_anchor=(0.005, legend_y(fig)),
               ncol=3, frameon=False, fontsize=9.5, labelcolor=theme["text"], handletextpad=0.2)
    top = header(fig, "Latency percentiles, one thread",
                 f"{config_note(d)}, no fsync. Each row runs from p50 to p99.9; the label is p99.9.", theme)
    fig.tight_layout(rect=(0, 0, 1, top), w_pad=2.5)
    return save(fig, out, "latency", mode)


def chart_sync(df, out, mode):
    theme = THEMES[mode]
    style(theme)
    stores = [s for s in ["lsm", "rocks", "bitcask"] if s in set(df["store"])]
    policies = [("none", "no fsync"), ("periodic", "fsync every second"), ("every", "fsync before every ack")]
    policies = [p for p in policies if p[0] in set(df["sync"])]
    fig, axes = plt.subplots(1, len(policies), figsize=(11, 4.2), squeeze=False)
    for ax, (p, label) in zip(axes.flat, policies):
        lines_panel(ax, df[df["sync"] == p], stores, theme)
        ax.set_title(f"sync={p}: {label}", pad=6)
    top = header(fig, "Durable writes: overwrites per second under each sync policy",
                 f"{config_note(df)}, overwrites of a filled store. Each panel has its own scale; with sync=every, "
                 "threads share fsyncs (group commit) in LSM-KV and RocksDB.", theme, legend=False)
    fig.tight_layout(rect=(0, 0, 0.97, top), w_pad=6.0)
    return save(fig, out, "sync", mode)


def chart_bloom(df, out, mode):
    theme = THEMES[mode]
    style(theme)
    stores = [s for s in ["lsm", "rocks"] if s in set(df["store"])]
    workloads = [w for w in ["readmissing", "readrandom"] if w in set(df["workload"])]
    lsm_missing = df[(df["store"] == "lsm") & (df["workload"] == "readmissing")].sort_values("bloom_bits")
    panels = len(workloads) + (1 if len(lsm_missing) else 0)
    fig, axes = plt.subplots(1, panels, figsize=(11, 3.3), squeeze=False)

    def label(s, bits):
        return f"{NAMES[s]}, {'no filter' if bits == 0 else f'{bits} bits/key'}"

    for ax, w in zip(axes.flat, workloads):
        sub = df[df["workload"] == w].sort_values(["store", "bloom_bits"], key=lambda c: c.map(
            {s: i for i, s in enumerate(stores)}) if c.name == "store" else c)
        hbars(ax, [label(r.store, int(r.bloom_bits)) for r in sub.itertuples()], list(sub["ops_per_sec"]),
              [theme["series"][r.store] for r in sub.itertuples()], theme)
        ax.set_title(f"{WORKLOADS[w]} (ops/s)", pad=6)
    if len(lsm_missing):
        ax = axes.flat[len(workloads)]
        hbars(ax, [label("lsm", int(b)) for b in lsm_missing["bloom_bits"]], list(lsm_missing["block_reads_per_op"]),
              [theme["series"]["lsm"]] * len(lsm_missing), theme, fmt=lambda v: f"{v:.2f}" if v >= 0.1 else f"{v:.3f}")
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_title("LSM-KV: block reads per miss", pad=6)
    top = header(fig, "What the Bloom filter buys",
                 f"{config_note(df)}, one thread. Block reads are block-cache misses per absent-key get; "
                 "RocksDB doesn't report them in this harness.", theme, legend=False)
    fig.tight_layout(rect=(0, 0, 1, top), w_pad=2.5)
    return save(fig, out, "bloom", mode)


def chart_amplification(throughput, compaction, out, mode):
    theme = THEMES[mode]
    style(theme)
    d = throughput[throughput["threads"] == 1]
    rows = []
    for w in ["fillrandom", "overwrite"]:
        for s in ["lsm", "rocks", "bitcask"]:
            r = d[(d["store"] == s) & (d["workload"] == w)]
            if len(r):
                rows.append((w, s, "LSM-KV, leveled" if s == "lsm" else NAMES[s], r.iloc[0]))
            if s == "lsm" and compaction is not None:
                u = compaction[compaction["workload"] == w]
                if len(u):
                    rows.append((w, s, "LSM-KV, universal", u.iloc[0]))
    panels = [("fillrandom", "write_amp", "Write amplification, fillrandom"),
              ("overwrite", "write_amp", "Write amplification, overwrite"),
              ("overwrite", "disk_amp", "Space amplification, overwrite")]
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.3), squeeze=False)
    for ax, (w, col, title) in zip(axes.flat, panels):
        sel = [(label, s, r[col]) for ww, s, label, r in rows if ww == w and pd.notna(r[col])]
        hbars(ax, [l for l, _, _ in sel], [v for _, _, v in sel], [theme["series"][s] for _, s, _ in sel], theme,
              fmt=lambda v: f"{v:.2f}")
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_title(title, pad=6)
    top = header(fig, "Write and space amplification (lower is better)",
                 f"{config_note(d)}. Write: bytes written to disk (log, flushes, compactions) per byte of user data. "
                 "Space: bytes on disk per live byte.", theme, legend=False)
    fig.tight_layout(rect=(0, 0, 1, top), w_pad=2.5)
    return save(fig, out, "amplification", mode)


def load_redis(dirs: list[Path]) -> list[tuple[dict, pd.DataFrame]]:
    """Groups the redis-benchmark result directories by their settings (env.txt) and takes the median
    of each group's runs. Returns (settings, medians) pairs, one per distinct configuration."""
    groups: dict[str, tuple[dict, list[pd.DataFrame]]] = {}
    for d in dirs:
        settings = {}
        env = d / "env.txt"
        if env.exists():
            for line in env.read_text(encoding="utf-8").splitlines():
                if line.startswith("settings:"):
                    settings = dict(kv.split("=", 1) for kv in line.split(":", 1)[1].split())
        frames = []
        for name in ("redis", "lsmkv"):
            f = d / f"{name}.csv"
            if f.exists():
                t = pd.read_csv(f)
                t["server"] = name
                t["run"] = str(d)
                frames.append(t)
        if frames:
            key = " ".join(f"{k}={v}" for k, v in sorted(settings.items()))
            groups.setdefault(key, (settings, []))[1].extend(frames)
    result = []
    for settings, frames in groups.values():
        df = pd.concat(frames)
        df["test"] = df["test"].str.split().str[0]
        grouped = df.groupby(["server", "test"])
        med = grouped.median(numeric_only=True).reset_index()
        med["runs"] = grouped["run"].nunique().values
        result.append((settings, med))
    return result


def count(v: str | None) -> str:
    return f"{int(v):,}" if v and v.isdigit() else (v or "?")


def redis_name(settings: dict) -> str:
    return f"redis-{settings.get('FSYNC', 'x')}-P{settings.get('PIPELINE', 'x')}"


FSYNC_NOTE = {
    "always": "both fsync their log before replying (Redis appendfsync always, LSM-KV --fsync always)",
    "everysec": "both fsync their log once a second (Redis appendfsync everysec, LSM-KV --fsync everysec)",
    "no": "neither calls fsync (Redis appendfsync no, LSM-KV --fsync no)",
}


def chart_redis(settings: dict, med: pd.DataFrame, out, mode):
    theme = THEMES[mode]
    style(theme)
    fig, axes = plt.subplots(1, 2, figsize=(11, 2.6), squeeze=False)
    servers = [s for s in ["lsmkv", "redis"] if s in set(med["server"])]
    colors = {"lsmkv": theme["series"]["lsm"], "redis": theme["series"]["redis"]}
    for ax, (col, title, fmt) in zip(axes.flat, [("rps", "requests per second", rate),
                                                 ("p50_latency_ms", "median latency (ms)", lambda v: f"{v:.3f}")]):
        labels, values, cs = [], [], []
        for t in ["SET", "GET"]:
            for s in servers:
                r = med[(med["server"] == s) & (med["test"] == t)]
                if len(r):
                    labels.append(f"{t}, {NAMES[s]}")
                    values.append(float(r.iloc[0][col]))
                    cs.append(colors[s])
        hbars(ax, labels, values, cs, theme, fmt=fmt)
        if col != "rps":
            ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_title(title, pad=6)
    runs = int(med["runs"].min())
    fsync = settings.get("FSYNC", "?")
    pipeline = settings.get("PIPELINE", "?")
    top = header(fig, f"redis-benchmark against Redis and LSM-KV: fsync {fsync}, pipeline {pipeline}",
                 f"{settings.get('CLIENTS', '?')} clients, {count(settings.get('REQUESTS'))} requests, "
                 f"{count(settings.get('KEYSPACE'))} random keys, {settings.get('VALUE_SIZE', '?')}-byte values; "
                 f"{FSYNC_NOTE.get(fsync, fsync)}. Median of {runs} run{'s' if runs > 1 else ''}.",
                 theme, legend=False)
    fig.tight_layout(rect=(0, 0, 1, top), w_pad=2.5)
    return save(fig, out, redis_name(settings), mode)


def table(df: pd.DataFrame, index, columns, values, fmt) -> str:
    p = df.pivot_table(index=index, columns=columns, values=values, aggfunc="first", observed=True)
    if index == "workload":
        p = p.reindex([w for w in WORKLOADS if w in p.index])
    head = [" / ".join(index) if isinstance(index, list) else index]
    cols = list(p.columns)
    head += [" ".join(NAMES.get(x, str(x)) for x in c) if isinstance(c, tuple) else NAMES.get(c, str(c))
             for c in cols]
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for idx, row in p.iterrows():
        name = " / ".join(str(i) for i in idx) if isinstance(idx, tuple) else str(idx)
        lines.append("| " + " | ".join([name] + ["" if pd.isna(v) else fmt(v) for v in row]) + " |")
    return "\n".join(lines)


def comma(v: float) -> str:
    return f"{v:,.0f}"


def tables(throughput, sync, bloom, compaction, redis) -> str:
    parts = []
    if throughput is not None:
        for t in sorted(set(throughput["threads"])):
            d = throughput[throughput["threads"] == t].copy()
            d["store"] = pd.Categorical(d["store"], STORES)
            parts.append(f"#### Operations per second, {t} thread{'s' if t > 1 else ''} ({config_note(d)})\n\n"
                         + table(d, "workload", "store", "ops_per_sec", comma))
        d = throughput[throughput["threads"] == 1].copy()
        for col, label in [("p50_us", "p50"), ("p99_us", "p99"), ("p999_us", "p99.9")]:
            d["store"] = pd.Categorical(d["store"], STORES)
            parts.append(f"#### {label} latency in µs, 1 thread\n\n" + table(d, "workload", "store", col,
                                                                              lambda v: f"{v:,.1f}"))
        for col, label in [("write_amp", "Write amplification"), ("write_amp_no_wal", "Write amplification without the log"),
                           ("disk_amp", "Disk bytes / live bytes")]:
            sub = d[d["workload"].isin(["fillseq", "fillrandom", "overwrite", "mixed50"])]
            parts.append(f"#### {label}, 1 thread\n\n" + table(sub, "workload", "store", col, lambda v: f"{v:.2f}"))
    if compaction is not None:
        parts.append("#### LSM-KV with universal compaction, 1 thread\n\n"
                     + table(compaction, "workload", "compaction", ["ops_per_sec", "write_amp", "disk_amp"],
                             lambda v: f"{v:,.2f}" if v < 100 else comma(v)))
    if sync is not None:
        d = sync.copy()
        d["store"] = pd.Categorical(d["store"], STORES)
        d["sync"] = pd.Categorical(d["sync"], ["none", "periodic", "every"])
        parts.append(f"#### Overwrites per second by sync policy ({config_note(d)})\n\n"
                     + table(d, ["store", "sync"], "threads", "ops_per_sec", comma))
        e = d[d["sync"] == "every"]
        parts.append("#### Writes per fsync with sync=every\n\n" + table(e, "store", "threads", "writes_per_sync",
                                                                          lambda v: f"{v:.1f}"))
    if bloom is not None:
        parts.append(f"#### Bloom filter ({config_note(bloom)}, 1 thread)\n\n"
                     + table(bloom, ["store", "workload"], "bloom_bits", ["ops_per_sec", "block_reads_per_op"],
                             lambda v: f"{v:.3f}" if v < 100 else comma(v)))
    for settings, med in redis or []:
        title = ", ".join(f"{k.lower()} {v}" for k, v in settings.items())
        parts.append(f"#### redis-benchmark: {title} (median of {int(med['runs'].min())})\n\n"
                     + table(med, "test", "server", ["rps", "p50_latency_ms", "p99_latency_ms"],
                             lambda v: f"{v:.3f}" if v < 100 else comma(v)))
    return "\n\n".join(parts) + "\n"


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results", type=Path)
    ap.add_argument("--redis", type=Path, action="append", default=[])
    ap.add_argument("--out", type=Path, default=Path("docs/img"))
    ap.add_argument("--tables", type=Path, help="also write the median tables as Markdown to this file")
    args = ap.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)

    throughput = load(args.results, "throughput")
    sync = load(args.results, "sync")
    bloom = load(args.results, "bloom")
    compaction = load(args.results, "compaction")
    redis = load_redis(args.redis)

    written = []
    for mode in THEMES:
        if throughput is not None:
            written.append(chart_throughput(throughput, args.out, mode))
            written.append(chart_scaling(throughput, args.out, mode))
            written.append(chart_latency(throughput, args.out, mode))
            written.append(chart_amplification(throughput, compaction, args.out, mode))
        if sync is not None:
            written.append(chart_sync(sync, args.out, mode))
        if bloom is not None:
            written.append(chart_bloom(bloom, args.out, mode))
        for settings, med in redis:
            written.append(chart_redis(settings, med, args.out, mode))
    for p in written:
        print(p)
    if args.tables:
        args.tables.write_text(tables(throughput, sync, bloom, compaction, redis), encoding="utf-8")
        print(args.tables)
    if not written:
        print("nothing to plot: give --results and/or --redis", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
