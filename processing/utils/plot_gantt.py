"""Gantt chart of the in-situ analytics calls of one or more gys_deisa_bench jobs.

usage: python processing/utils/plot_gantt.py <job folder> [<job folder> ...] [-o gantt.png]

A job folder holds the sim.log and analytics.log of one run. Each analytics call is drawn from
its start to its end on one row per diagnostic. The x axis is the simulation timestep: wall-clock
times are placed on it from the time at which rank 0 started each timestep, and extrapolated
with the mean timestep duration after the end of the simulation. The number above a bar is the
timestep of the data the call processed. Successive calls alternate between two lanes so that
overlapping calls stay visible; calls shorter than MIN_WIDTH timesteps are drawn MIN_WIDTH wide.
"""

import argparse
import os
import re

import matplotlib.pyplot as plt
import numpy as np

ROWS = {"diagnostics": "fluid moments", "moments_dt": "moments derivative", "hyperblock": "hyperblock",
        "checkpoint": "checkpoint", "pca": "PCA"}
COLORS = {"diagnostics": "#4c78a8", "moments_dt": "#72b7b2", "hyperblock": "#f58518",
          "checkpoint": "#54a24b", "pca": "#b279a2"}
MIN_WIDTH = 0.2

STEP_RE = re.compile(r"\[gantt\] timestep=(\d+) time=([\d.]+)")
END_RE = re.compile(r"\[gantt\] end time=([\d.]+)")
CALL_RE = re.compile(r"\[gantt\] (\w+) iter=(-?\d+) start=([\d.]+) end=([\d.]+)")


def backend(job):
    if os.path.exists(os.path.join(job, "ray-head.log")):
        return "deisa-ray"
    if os.path.exists(os.path.join(job, "scheduler.log")):
        return "deisa-dask"
    return "unknown backend"


def read_job(job):
    steps, end = {}, None
    for line in open(os.path.join(job, "sim.log"), errors="replace"):
        if match := STEP_RE.search(line):
            steps[int(match.group(1))] = float(match.group(2))
        elif match := END_RE.search(line):
            end = float(match.group(1))
    calls = []
    for line in open(os.path.join(job, "analytics.log"), errors="replace"):
        if match := CALL_RE.search(line):
            name, it, start, stop = match.groups()
            calls.append((name, int(it), float(start), float(stop)))
    if len(steps) < 2:
        raise SystemExit(f"{job}: fewer than 2 '[gantt] timestep=' lines in sim.log")
    if not calls:
        raise SystemExit(f"{job}: no '[gantt]' call lines in analytics.log")
    timesteps = np.array(sorted(steps))
    times = np.array([steps[t] for t in timesteps])
    return timesteps, times, end, calls


def to_timestep(t, timesteps, times):
    """Simulation timestep reached at wall-clock time t."""
    dt = (times[-1] - times[0]) / (timesteps[-1] - timesteps[0])
    if t <= times[0]:
        return timesteps[0] + (t - times[0]) / dt
    if t >= times[-1]:
        return timesteps[-1] + (t - times[-1]) / dt
    return float(np.interp(t, times, timesteps))


def plot_job(ax, job):
    timesteps, times, end, calls = read_job(job)
    names = [name for name in ROWS if any(call[0] == name for call in calls)]
    lane = {name: 0 for name in names}
    for row, name in enumerate(names):
        for _, it, start, stop in sorted(c for c in calls if c[0] == name):
            x0, x1 = to_timestep(start, timesteps, times), to_timestep(stop, timesteps, times)
            y = row + (0.05 if lane[name] == 0 else -0.4)
            ax.broken_barh([(x0, max(x1 - x0, MIN_WIDTH))], (y, 0.35), facecolors=COLORS[name],
                           edgecolors="black", linewidth=0.4)
            ax.text(x0, y - 0.02, str(it), fontsize=6, va="bottom")
            lane[name] ^= 1
    if end is not None:
        x_end = to_timestep(end, timesteps, times)
        ax.axvline(x_end, color="black", linestyle="--", linewidth=1)
        ax.text(x_end, len(names) - 0.45, " end of simulation", fontsize=7, va="top")
    ax.set_yticks(range(len(names)), [ROWS[name] for name in names])
    ax.set_ylim(-0.6, len(names) - 0.4)
    ax.invert_yaxis()
    ax.grid(axis="x", alpha=0.3)
    ax.set_title(f"{backend(job)}  ({os.path.basename(os.path.normpath(job))})", fontsize=10)

    print(f"{backend(job)}: {job}")
    for name in names:
        rows = [c for c in calls if c[0] == name]
        total = sum(stop - start for _, _, start, stop in rows)
        lag = max(to_timestep(stop, timesteps, times) - it for _, it, _, stop in rows)
        print(f"  {ROWS[name]:<14} {len(rows):3d} calls, {total:9.2f} s in total, "
              f"finished at most {lag:6.1f} timesteps after its data")


parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
parser.add_argument("jobs", nargs="+")
parser.add_argument("-o", "--output", default="gantt.png")
args = parser.parse_args()

fig, axes = plt.subplots(len(args.jobs), 1, figsize=(12, 2.2 + 1.6 * len(args.jobs)), sharex=True, squeeze=False)
for ax, job in zip(axes[:, 0], args.jobs):
    plot_job(ax, job)
axes[-1, 0].set_xlabel("simulation timestep")
fig.tight_layout()
fig.savefig(args.output, dpi=150)
print(f"written {args.output}")
