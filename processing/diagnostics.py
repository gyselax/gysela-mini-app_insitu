"""In-situ analytics (deisa) for gys_deisa_bench, launched next to the simulation.

- Every Output.nbiter_diag iterations:
  - fluid moments of fdistribu (n, ux, uy, T), written to fluid_moments/fluid_moments_iter<iter>.h5;
  - fifth-order time derivative of the fluid moments, wherever its stencil is available,
    written to fluid_moments_dt/dfluid_moments_dt_iter<iter>.h5;
  - fifth-order time derivative of the fdistribu hyperblock, wherever its stencil is
    available, written to hyperblock_dfdt/dfdistribu_dt_iter<iter>.h5.
- Whenever the previous checkpoint has been written: checkpoint of fdistribu, written to
  checkpoint/fdistribu_iter<iter>_c<chunk>.h5 with one file per chunk, <chunk> being the chunk
  location (i-j-...), by the task holding the chunk (see processing/per_chunk_netcdf.py).
- Every Output.nbiter_pca iterations: mergeable PCA of fdistribu.

What the simulation shares and when is set in simulations/deisa_bench/params/pdi_out_diags.yaml.

DEISA_VERSION=dask (default) or ray selects the deisa backend; the simulation must use the
same one. deisa-dask runs each callback in its own thread, deisa-ray runs them one after the
other, so with deisa-ray the checkpoint and PCA callbacks only start their tasks and a
background thread acknowledges or adopts the results once they have finished.

Reports on the analytics, written in the working directory:
- deisa-dask: dask-report.html, the Dask performance report (task stream, worker profiles,
  bandwidth) of the whole execute_callbacks();
- deisa-ray: ray_tasks/<host>-<pid>.csv, the start and end of every Dask task as run by each
  Ray worker, and ray-timeline.json, the Ray timeline (open it in https://ui.perfetto.dev).
"""

import collections
import contextlib
import csv
import os
import socket
import threading
import time
import traceback
from pathlib import Path

import dask
import dask.array as da
import matplotlib.pyplot as plt
import pandas as pd
import xarray as xr

DEISA_VERSION = os.environ.get("DEISA_VERSION", "dask").lower()

if DEISA_VERSION == "ray":
    import ray
    from deisa.ray import Deisa, MergeablePCA
    from deisa.ray.types import Window
    from ray.util.dask import RayDaskCallback

    from processing.ray_memory_sampler import RayMemorySampler

    # deisa-ray has no precompute option
    REGISTER_OPTIONS = {}
elif DEISA_VERSION == "dask":
    from deisa.core import Window
    from deisa.dask import Deisa, MergeablePCA
    from distributed import performance_report
    from distributed.diagnostics import MemorySampler

    REGISTER_OPTIONS = {"precompute": False}
else:
    raise ValueError(f"DEISA_VERSION must be 'dask' or 'ray', got {DEISA_VERSION!r}")

from processing.finite_differences import FD_POINTS, FD_TARGET_INDEX, derivative_weights
from processing.hyperblock import HYPERBLOCK_SPECIES, hyperblock_slices
from processing.moments import fluid_moments
from processing.per_chunk_netcdf import chunk_writes

CHECKPOINT_WRITE_DONE = "checkpoint_write_done"
ANALYTICS_DONE = "analytics_done"

# Absolute paths, as the Dask workers write into these files too
FLUID_MOMENTS_DIR = Path("fluid_moments").resolve()
FLUID_MOMENTS_DT_DIR = Path("fluid_moments_dt").resolve()
HYPERBLOCK_DIR = Path("hyperblock_dfdt").resolve()
CHECKPOINT_DIR = Path("checkpoint").resolve()
RAY_TASKS_DIR = Path("ray_tasks").resolve()
DASK_REPORT = "dask-report.html"
RAY_TIMELINE = "ray-timeline.json"
for directory in (FLUID_MOMENTS_DIR, FLUID_MOMENTS_DT_DIR, HYPERBLOCK_DIR, CHECKPOINT_DIR):
    directory.mkdir(parents=True, exist_ok=True)

timers = {"diagnostics": 0.0, "moments_dt": 0.0, "hyperblock": 0.0, "checkpoint": 0.0, "pca": 0.0}
_TIMERS_LOCK = threading.Lock()


def _add_time(name, t0, iteration):
    t1 = time.time()
    with _TIMERS_LOCK:
        timers[name] += t1 - t0
        # One line per call, for the Gantt of the callbacks
        print(f"[gantt] {name} iter={iteration} start={t0:.6f} end={t1:.6f}", flush=True)


def _write_netcdf(dataset, path):
    # Under deisa-ray, xarray cannot write dask arrays lazily: compute them first.
    if DEISA_VERSION == "ray":
        dataset = dataset.compute()
    dataset.to_netcdf(path, engine="h5netcdf")


class SlidingWindow:
    """Thread-safe window over the outputs of the last diagnostic steps.

    Callbacks may finish out of order, so each one calls expect() when it starts, to record
    the order of the steps, then push() with its output. push() returns the groups of `size`
    consecutive steps whose outputs are now all available. Each group is returned once.

    Attributes:
        _size: number of consecutive steps in a group.
        _keep: maximum number of steps remembered, the oldest being dropped first.
        _steps: expected steps, in order.
        _values: output of each step, by step.
        _done: target steps of the groups already returned.
        _lock: protects the window against concurrent callbacks.
    """

    def __init__(self, size=FD_POINTS, keep=2 * FD_POINTS):
        self._size = size
        self._keep = keep
        self._steps = collections.deque()  # expected steps, in order
        self._values = {}
        self._done = set()
        self._lock = threading.Lock()

    def expect(self, iteration):
        with self._lock:
            self._steps.append(iteration)
            while len(self._steps) > self._keep:
                self._values.pop(self._steps.popleft(), None)

    def push(self, iteration, value):
        with self._lock:
            if iteration not in self._steps:
                return []
            self._values[iteration] = value
            steps = list(self._steps)
            ready = []
            for first in range(len(steps) - self._size + 1):
                # stencil holds the 6 iter numbers of the position being tried
                stencil = steps[first:first + self._size]
                target = stencil[FD_TARGET_INDEX]
                if target in self._done or any(it not in self._values for it in stencil):
                    continue
                self._done.add(target)
                ready.append([(it, self._values[it]) for it in stencil])
            return ready


moments_window = SlidingWindow()


def write_moments_derivative(stencil):
    """Fifth-order time derivative of the fluid moments at the target step of the stencil.

    Args:
        stencil: list of the 6 (step, moments) pairs, in step order; the target is the 4th.
    """
    iters = [it for it, _ in stencil]
    steps = [moments for _, moments in stencil]
    target = steps[FD_TARGET_INDEX]
    weights = derivative_weights([moments.attrs["time"] for moments in steps], target.attrs["time"])
    dataset = xr.Dataset(
        {f"d{name}_dt": sum(w * moments[name].variable for w, moments in zip(weights, steps)) for name in target.data_vars},
        coords=target.coords,
        attrs={**target.attrs, "derivative_iters": iters, "derivative_order": FD_POINTS - 1},
    )
    _write_netcdf(dataset, FLUID_MOMENTS_DT_DIR / f"dfluid_moments_dt_iter{iters[FD_TARGET_INDEX]:05d}.h5")


# Thread acknowledging the last checkpoint started under deisa-ray
checkpoint_thread = None


def _acknowledge_when_written(iteration, writes, t0):
    """Wait for the per-chunk writes of a deisa-ray checkpoint, then acknowledge it.

    A failed write is reported and acknowledged too, so that the simulation keeps
    launching checkpoints.
    """
    try:
        ray.get(writes)
    except Exception:
        print(f"Checkpoint of iter {iteration} failed:", flush=True)
        traceback.print_exc()
    deisa.set(CHECKPOINT_WRITE_DONE, 1, iteration)
    _add_time("checkpoint", t0, iteration)


if DEISA_VERSION == "ray":

    class TaskTimerCallback(RayDaskCallback):
        """Records when each Dask task starts and ends, from inside the Ray worker running it.

        Each worker appends one row per task (key, start, end, duration, in seconds since the
        epoch) to its own file, <out_dir>/<host>-<pid>.csv.
        """

        def __init__(self, out_dir):
            super().__init__()
            self.out_dir = str(out_dir)

        def _ray_pretask(self, key, object_refs):
            return time.time()

        def _ray_posttask(self, key, result, pre_state):
            end = time.time()
            path = os.path.join(self.out_dir, f"{socket.gethostname()}-{os.getpid()}.csv")
            with open(path, "a", newline="") as rows:
                csv.writer(rows).writerow([repr(key), f"{pre_state:.6f}", f"{end:.6f}", f"{end - pre_state:.6f}"])


# ---------------------------------------------------------------------------
# Deisa analytics callbacks - receive data assembled from all MPI ranks
# ---------------------------------------------------------------------------

deisa = Deisa()


@deisa.register("fdistribu", "deltat", "MeshX", "MeshY", "MeshVx", "MeshVy", **REGISTER_OPTIONS)
def compute_fluid_moments(fdistribu, deltat, MeshX, MeshY, MeshVx, MeshVy):
    """Fluid moments of fdistribu at this diagnostic step, and their time derivative.

    The window keeps the moments as numpy arrays.
    """
    t0 = time.time()
    iteration = int(fdistribu[-1].t)
    moments_window.expect(iteration)
    moments = fluid_moments(fdistribu[-1], MeshVx[-1], MeshVy[-1])
    dataset = xr.Dataset(
        {name: (("species", "x", "y"), field) for name, field in moments.items()},
        coords={"species": range(fdistribu[-1].shape[0]), "x": MeshX[-1], "y": MeshY[-1]},
        attrs={"iter": iteration, "time": iteration * float(deltat[-1][0])},
    ).compute()
    _write_netcdf(dataset, FLUID_MOMENTS_DIR / f"fluid_moments_iter{iteration:05d}.h5")
    _add_time("diagnostics", t0, iteration)

    # stencil holds the 6 steps and their moments
    for stencil in moments_window.push(iteration, dataset):
        t0 = time.time()
        write_moments_derivative(stencil)
        _add_time("moments_dt", t0, iteration)


@deisa.register(Window("fdistribu_hyperblock", FD_POINTS), "fdistribu", "deltat",
                "MeshX", "MeshY", "MeshVx", "MeshVy", **REGISTER_OPTIONS)
def write_hyperblock_derivative(fdistribu_hyperblock, fdistribu, deltat, MeshX, MeshY, MeshVx, MeshVy):
    """Fifth-order time derivative of the hyperblock, wherever its stencil is available.

    The window holds the 4D (x, y, vx, vy) hyperblock of the last FD_POINTS diagnostic
    steps. Once it is full, the derivative is taken at its step FD_TARGET_INDEX, from the
    steps 3 before to 2 after it, and written to hyperblock_dfdt/dfdistribu_dt_iter<iter>.h5
    with the mesh coordinates of the hyperblock. The first 3 and last 2 diagnostic steps
    of the run have no derivative.
    """
    if len(fdistribu_hyperblock) < FD_POINTS:
        return
    t0 = time.time()
    iters = [int(block.t) for block in fdistribu_hyperblock]
    target = iters[FD_TARGET_INDEX]
    dt = float(deltat[-1][0])
    weights = derivative_weights([it * dt for it in iters], target * dt)
    dfdt = sum(w * block for w, block in zip(weights, fdistribu_hyperblock))
    x, y, vx, vy = hyperblock_slices(fdistribu[-1].shape, fdistribu[-1].chunksize)
    dataset = xr.Dataset(
        {"dfdistribu_dt": (("x", "y", "vx", "vy"), dfdt)},
        coords={"x": MeshX[-1][x], "y": MeshY[-1][y], "vx": MeshVx[-1][vx], "vy": MeshVy[-1][vy]},
        attrs={
            "iter": target,
            "time": target * dt,
            "species": HYPERBLOCK_SPECIES,
            "derivative_iters": iters,
            "derivative_order": FD_POINTS - 1,
        },
    )
    _write_netcdf(dataset, HYPERBLOCK_DIR / f"dfdistribu_dt_iter{target:05d}.h5")
    _add_time("hyperblock", t0, iters[-1])


@deisa.register("fdistribu", "checkpoint_trigger", "deltat", "MeshX", "MeshY", "MeshVx", "MeshVy",
                **REGISTER_OPTIONS)
def write_checkpoint(fdistribu, checkpoint_trigger, deltat, MeshX, MeshY, MeshVx, MeshVy):
    """Write fdistribu with one file per chunk, then acknowledge the write.

    Fires at the diagnostic steps where the simulation sends checkpoint_trigger, i.e.
    as soon as the previous checkpoint has been written. The acknowledgement is sent
    even if the write fails, so that the simulation keeps launching checkpoints.
    """
    if DEISA_VERSION == "ray":
        start_checkpoint_ray(fdistribu, deltat, MeshX, MeshY, MeshVx, MeshVy)
        return
    t0 = time.time()
    iteration = int(fdistribu[-1].t)
    try:
        checkpoint_writes(fdistribu, deltat, MeshX, MeshY, MeshVx, MeshVy).compute()
    except Exception:
        print(f"Checkpoint of iter {iteration} failed:", flush=True)
        traceback.print_exc()
    finally:
        deisa.set(CHECKPOINT_WRITE_DONE, 1, iteration)
        _add_time("checkpoint", t0, iteration)


def checkpoint_writes(fdistribu, deltat, MeshX, MeshY, MeshVx, MeshVy):
    """Dask array whose computation writes the checkpoint of fdistribu, one file per chunk."""
    iteration = int(fdistribu[-1].t)
    meshes = da.compute(MeshX[-1], MeshY[-1], MeshVx[-1], MeshVy[-1])
    return chunk_writes(
        {"fdistribu": fdistribu[-1]},
        ("species", "x", "y", "vx", "vy"),
        {"species": range(fdistribu[-1].shape[0]), **dict(zip(("x", "y", "vx", "vy"), meshes))},
        CHECKPOINT_DIR,
        prefix=f"fdistribu_iter{iteration:05d}",
        attrs={"iter": iteration, "time": iteration * float(deltat[-1][0])},
    )


def start_checkpoint_ray(fdistribu, deltat, MeshX, MeshY, MeshVx, MeshVy):
    """Start the per-chunk writes of the checkpoint, and a thread acknowledging them once
    they have finished, then return without waiting for them.

    With ray_persist, Ray's dask scheduler returns as soon as the write tasks are submitted,
    with the references of their results. The graph is not optimized, as fusing a chunk into its
    write task hides its reference from Ray, which then cannot run the task where the chunk is.
    """
    global checkpoint_thread
    t0 = time.time()
    iteration = int(fdistribu[-1].t)
    try:
        (persisted,) = dask.persist(
            checkpoint_writes(fdistribu, deltat, MeshX, MeshY, MeshVx, MeshVy), ray_persist=True, optimize_graph=False)
        graph = persisted.__dask_graph__()
        # Graph values are the result references, possibly wrapped in a DataNode
        writes = [getattr(graph[key], "value", graph[key]) for key in dask.core.flatten(persisted.__dask_keys__())]
    except Exception:
        print(f"Checkpoint of iter {iteration} failed:", flush=True)
        traceback.print_exc()
        deisa.set(CHECKPOINT_WRITE_DONE, 1, iteration)
        _add_time("checkpoint", t0, iteration)
        return
    checkpoint_thread = threading.Thread(target=_acknowledge_when_written, args=(iteration, writes, t0), daemon=True)
    checkpoint_thread.start()


def _finish_pca_ray(pca, refs, iteration, shape, t_start):
    """Wait for the merge tree submitted by start_pca_ray, adopt it, and log its result.

    A failed PCA is reported too, and still counts in the timers, so that a failure is
    visible in the Gantt lines instead of silently disappearing.
    """
    try:
        summary = ray.get(refs)[0]
        # Install the merged summary the same way fit() does, now that it is materialized
        pca._adopt_summary(summary, int(summary.mean.shape[0]))
        t_end = time.time()
        print(f"[pca] t={iteration} shape={shape} start={t_start:.6f} end={t_end:.6f} "
              f"duration={t_end - t_start:.3f}s explained_ratio={pca.explained_variance_ratio_.round(4).tolist()}",
              flush=True)
    except Exception:
        print(f"PCA of iter {iteration} failed:", flush=True)
        traceback.print_exc()
    finally:
        _add_time("pca", t_start, iteration)


def start_pca_ray(fdistribu_pca):
    """Submit the merge tree of the PCA and a thread waiting for it, then return without waiting.

    Mirrors start_checkpoint_ray: with ray_persist, Ray's dask scheduler returns as soon as the
    tasks are submitted, with the references of their results. The graph is not optimized, for
    the same reason as the checkpoint: fusing a chunk into its task hides its reference from Ray,
    which then cannot run the task where the chunk is.
    """
    x = fdistribu_pca[-1]
    iteration = int(x.t)
    shape = x.shape
    t_start = time.time()
    # Features along x and y, which is never split across ranks. x and y are moved to the last axes
    # because MergeablePCA only orders the axes correctly when the feature axes are already last.
    # Using a rechunk to use 128MiB chunks for simu_index=1 ( (x, y).shape = (512, 512) )
    pca = MergeablePCA(n_components=3, feature_axes=(3, 4), local_rank=8)
    try:
        delayed_pca = pca._fit_dask_delayed(x.transpose(0, 3, 4, 1, 2).rechunk({1: 1, 2: 64}))
        (persisted,) = dask.persist(delayed_pca, ray_persist=True, optimize_graph=False)
        graph = persisted.__dask_graph__()
        # Graph values are the result references, possibly wrapped in a DataNode
        refs = [getattr(graph[key], "value", graph[key]) for key in dask.core.flatten(persisted.__dask_keys__())]
    except Exception:
        print(f"PCA of iter {iteration} failed:", flush=True)
        traceback.print_exc()
        _add_time("pca", t_start, iteration)
        return
    thread = threading.Thread(target=_finish_pca_ray, args=(pca, refs, iteration, shape, t_start), daemon=True)
    thread.start()


@deisa.register("fdistribu_pca", **REGISTER_OPTIONS)
def mergeable_pca(fdistribu_pca):
    """Mergeable PCA of the vx slab of fdistribu, every Output.nbiter_pca iterations.

    With deisa-ray, the merge tree is submitted and a thread adopts the result later, so the
    callback returns before the PCA has finished.
    """
    if DEISA_VERSION == "ray":
        start_pca_ray(fdistribu_pca)
        return

    x = fdistribu_pca[-1]
    iteration = int(x.t)

    t_start = time.time()
    # Features along x and y, which is never split across ranks. x and y are moved to the last axes
    # because MergeablePCA only orders the axes correctly when the feature axes are already last.
    # pca = MergeablePCA(n_components=3, feature_axes=(3, 4), local_rank=8).fit(x.transpose(0, 3, 4, 1, 2))
    # Using a rechunk to use 128MiB chunks for simu_index=1 ( (x, y).shape = (512, 512) )
    pca = MergeablePCA(n_components=3, feature_axes=(3, 4), local_rank=8).fit(x.transpose(0, 3, 4, 1, 2).rechunk({1: 1, 2: 64}))
    # Features along x, which is never split across ranks. x is moved to the last axis because
    # MergeablePCA only orders the axes correctly when the feature axes are already last.
    # pca = MergeablePCA(n_components=3, feature_axes=(4,)).fit(x.transpose(0, 2, 3, 4, 1))
    t_end = time.time()

    print(f"[pca] t={iteration} shape={x.shape} start={t_start:.6f} end={t_end:.6f} "
          f"duration={t_end - t_start:.3f}s explained_ratio={pca.explained_variance_ratio_.round(4).tolist()}",
          flush=True)
    _add_time("pca", t_start, iteration)


# MemorySampler needs a Dask distributed client, which deisa-ray does not have
samplers = {}
if DEISA_VERSION == "dask":
    samplers = {
        "all_callbacks": MemorySampler(),
        "spilled_memory": MemorySampler(),
    }
elif DEISA_VERSION == "ray":
    # Same two labels, sampled from the Ray object store and the spill directory
    samplers = {
        "all_callbacks": RayMemorySampler(),
        "spilled_memory": RayMemorySampler(),
    }

# Closest measure to display in the summary, per backend
measures = {
    "all_callbacks": "process" if DEISA_VERSION == "dask" else "object_store",
    "spilled_memory": "spilled",
}

with contextlib.ExitStack() as sampling:
    if samplers:
        sampling.enter_context(samplers["all_callbacks"].sample("all_callbacks"))
        sampling.enter_context(samplers["spilled_memory"].sample("spilled_memory", measure="spilled"))
    if DEISA_VERSION == "dask":
        sampling.enter_context(deisa.client.as_current())
        sampling.enter_context(performance_report(filename=DASK_REPORT))
    else:
        RAY_TASKS_DIR.mkdir(parents=True, exist_ok=True)
        sampling.enter_context(TaskTimerCallback(RAY_TASKS_DIR))
    t0 = time.time()

    try:
        deisa.execute_callbacks()
        if checkpoint_thread is not None:
            checkpoint_thread.join()
    finally:
        # The simulation owns the arrays it sends to deisa-ray, so it waits for this before exiting
        if DEISA_VERSION == "ray":
            deisa.set(ANALYTICS_DONE, 1, 0)

    print("Time analytics:", time.time() - t0, flush=True)
    print("Time diagnostics:", timers["diagnostics"], flush=True)
    print("Time moments derivative:", timers["moments_dt"], flush=True)
    print("Time hyperblock:", timers["hyperblock"], flush=True)
    print("Time checkpoint:", timers["checkpoint"], flush=True)
    print("Time pca:", timers["pca"], flush=True)

    # Same lines for both backends, so the two analytics.log can be diffed directly.
    # Dask "process" is the workers' RSS, Ray "object_store" is what the object store
    # holds: those are the closest analogues, not the same quantity (see
    # processing/ray_memory_sampler.py).
    for label in measures:
        values = [value for _, value in samplers[label].samples.get(label, [])]
        if values:
            print(
                f"Memory [{label}] ({measures[label]}): peak={max(values) / 2**30:.2f} GiB "
                f"mean={sum(values) / len(values) / 2**30:.2f} GiB samples={len(values)}",
                flush=True,
            )
        else:
            print(f"Memory [{label}] ({measures[label]}): no samples", flush=True)

if DEISA_VERSION == "ray":
    ray.timeline(filename=RAY_TIMELINE)

plots = {
    "all_callbacks": "mem_consumption_analytics.png",
    "spilled_memory": "spilled_mem_analytics.png",
}
for name, filename in plots.items():
    if name not in samplers:
        continue
    samplers[name].plot()
    plt.savefig(filename)
    plt.clf()

csv_files = {
    "all_callbacks": "memory_samples.csv",
    "spilled_memory": "memory_spilled_samples.csv",
}
for name, filename in csv_files.items():
    if name not in samplers:
        continue
    df = pd.DataFrame(
        samplers[name].samples[name],
        columns=["time", "memory"],
    )
    df.to_csv(filename, index=False)

