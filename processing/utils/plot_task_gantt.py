"""Gantt chart of the Dask tasks run by the in-situ analytics of one or more gys_deisa_bench jobs.

usage: python processing/utils/plot_task_gantt.py <job folder> [<job folder> ...] [-o task_gantt.png]

A job folder holds the reports written by processing/diagnostics.py:
- deisa-dask: dask-report.html, whose task stream gives every task with its worker thread;
- deisa-ray: ray-timeline.json, every task run by each Ray worker. A task lasts from its start
  to its end in the worker, including the time it waits for its inputs.

Each job gets one panel with one row per Dask worker thread (deisa-dask) or Ray worker process
(deisa-ray), the x axis being the time since its first task. Tasks are coloured by kind, and
drawn at least MIN_WIDTH of the time span wide so that short tasks stay visible.
"""

import argparse
import base64
import json
import os
import re

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import Patch

# Kind of a task, from the first pattern its name matches
KINDS = [
    ("checkpoint write", "#54a24b", r"^(append_chunk|.*_write_node_file_ray|(.*-)?write)$"),
    ("moments/hyperblock write", "#f58518", r"^store-map$"),
    ("PCA", "#ff9da6", r"^(local|merge)_pca"),
    ("sum (reductions)", "#4c78a8", r"^sum(-partial|-aggregate)?$"),
    ("transfer", "#e45756", r"^transfer-"),
    ("rechunk", "#b279a2", r"rechunk"),
    ("arithmetic", "#72b7b2", r"^(mul|add|sub|truediv|pow|neg)$"),
    ("moments gathering", "#eeca3b", r"^(mul|truediv)-finalize"),
    ("bridge data", "#bab0ac", r"(^from-value|^concatenate|^getitem|finalize|^Mesh|^deltat)"),
]
OTHER = ("other", "#9d755d")
MIN_WIDTH = 0.0015

HASH_RE = re.compile(r"-[0-9a-f]{32}$")

# Tasks submitted only to pre-start the Ray worker pool are not analytics work
WARMUP_RE = re.compile(r"warm[-_]?up", re.IGNORECASE)


def kind(name):
    for label, color, pattern in KINDS:
        if re.search(pattern, name):
            return label, color
    return OTHER


def task_name(key):
    """Name of a Dask task from the repr of its key, without the token."""
    match = re.match(r"""\(?['"]([^'"]+)['"]""", key)
    return HASH_RE.sub("", match.group(1) if match else key)


def _column(values):
    if isinstance(values, dict) and values.get("type") == "ndarray":
        array = values["array"]
        if isinstance(array, dict) and array.get("type") == "bytes":
            return np.frombuffer(base64.b64decode(array["data"]), dtype=values["dtype"]).tolist()
        return list(array)
    return values


def _task_stream(node):
    if isinstance(node, dict):
        data = node.get("data")
        if isinstance(data, dict):
            entries = data.get("entries", data)
            entries = dict(entries) if isinstance(entries, list) else entries
            if "duration" in entries and "worker_thread" in entries:
                return entries
        children = node.values()
    elif isinstance(node, list):
        children = node
    else:
        return None
    for child in children:
        if (found := _task_stream(child)) is not None:
            return found
    return None


def read_dask(job):
    """(row, name, start, end) of every task in the task stream of dask-report.html."""
    html = open(os.path.join(job, "dask-report.html")).read()
    doc = json.loads(re.search(r'<script type="application/json" id="[^"]+">\s*(.*?)\s*</script>', html, re.S).group(1))
    columns = {name: _column(values) for name, values in _task_stream(doc).items()}
    # The "start" column of the task stream is the middle of each task
    return [
        (thread, name, (middle - duration / 2) / 1000, (middle + duration / 2) / 1000)
        for thread, name, middle, duration in zip(
            columns["worker_thread"], columns["name"], columns["start"], columns["duration"])
    ]


def read_ray(job):
    """(row, name, start, end) of every task in ray-timeline.json."""
    tasks = []
    for event in json.load(open(os.path.join(job, "ray-timeline.json"))):
        category = event.get("cat", "")
        if event.get("ph") != "X" or not category.startswith("task::"):
            continue
        start = event["ts"] / 1e6
        name = task_name(category.removeprefix("task::").removeprefix("dask:"))
        if WARMUP_RE.search(name):
            continue
        tasks.append((f"{event['pid']} {event['tid']}", name, start, start + event["dur"] / 1e6))
    return tasks


def plot(ax, title, tasks, span):
    t0 = min(start for _, _, start, _ in tasks)
    rows = sorted({row for row, _, _, _ in tasks})
    index = {row: i for i, row in enumerate(rows)}
    bars = {}
    for row, name, start, end in tasks:
        label, color = kind(name)
        width = max(end - start, MIN_WIDTH * span)
        bars.setdefault((label, color), {}).setdefault(index[row], []).append((start - t0, width))
    order = [label for label, _, _ in KINDS] + [OTHER[0]]
    for (label, color), by_row in sorted(bars.items(), key=lambda item: order.index(item[0][0])):
        for i, spans in by_row.items():
            ax.broken_barh(spans, (i - 0.4, 0.8), facecolors=color, linewidth=0)
    ax.set_ylim(-1, len(rows))
    ax.set_yticks([])
    ax.set_ylabel(f"{len(rows)} rows")
    ax.set_title(title, loc="left", fontsize=10)
    ax.grid(axis="x", alpha=0.3)
    return {label: color for label, color in bars}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("jobs", nargs="+")
    parser.add_argument("-o", "--output", default="task_gantt.png")
    args = parser.parse_args()

    panels = []
    for job in args.jobs:
        if os.path.exists(os.path.join(job, "dask-report.html")):
            tasks, backend = read_dask(job), "deisa-dask: one row per Dask worker thread"
        elif os.path.exists(os.path.join(job, "ray-timeline.json")):
            tasks, backend = read_ray(job), "deisa-ray: one row per Ray worker process"
        else:
            raise SystemExit(f"{job}: neither dask-report.html nor ray-timeline.json")
        panels.append((f"{os.path.basename(os.path.normpath(job))} ({backend}, {len(tasks)} tasks)", tasks))

    span = max(max(end for _, _, _, end in tasks) - min(start for _, _, start, _ in tasks) for _, tasks in panels)
    fig, axes = plt.subplots(len(panels), 1, figsize=(14, 3.5 * len(panels)), sharex=True, squeeze=False)
    legend = {}
    for ax, (title, tasks) in zip(axes[:, 0], panels):
        legend.update(plot(ax, title, tasks, span))
    axes[-1, 0].set_xlabel("time since the first task (s)")
    axes[-1, 0].set_xlim(0, span * 1.01)
    order = [label for label, _, _ in KINDS] + [OTHER[0]]
    handles = [Patch(color=legend[label], label=label) for label in order if label in legend]
    fig.legend(handles=handles, loc="upper center", ncol=len(handles), frameon=False, fontsize=9, columnspacing=1.2)
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    fig.savefig(args.output, dpi=150)
    print(f"Gantt written to {args.output}")


if __name__ == "__main__":
    main()
