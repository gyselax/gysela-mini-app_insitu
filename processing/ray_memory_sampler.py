"""Memory sampling for the in-situ analytics, with one API for both deisa backends.

``distributed.diagnostics.MemorySampler`` samples the Dask scheduler's memory state.
:class:`RayMemorySampler` is its deisa-ray counterpart: same surface (a ``sample(label,
measure=..., interval=...)`` context manager, a ``samples`` dict of ``label -> [(time,
bytes)]``, ``to_pandas`` and ``plot``), so ``diagnostics.py`` treats the two backends
identically.

The measures are not the same quantity on both sides, by construction:

======================  ===============================  ==================================
measure                 deisa-dask (``distributed``)     deisa-ray (this module)
======================  ===============================  ==================================
``process``             sum of the workers' RSS          not available cluster-wide
``object_store``        n/a -- Dask has no object store  bytes held by the Ray object
                                                         store, cluster-wide
``spilled``             bytes spilled to disk            bytes spilled to disk, this node
``node``                n/a                              memory used on this node
======================  ===============================  ==================================

So compare ``process`` (Dask) with ``object_store`` (Ray) as "what the engine holds",
``spilled`` with ``spilled``, and use the cluster-wide node memory (IOPS
``probes.resource_sampling``) for a backend-agnostic headline number.
"""

from __future__ import annotations

import contextlib
import os
import threading
import time
from pathlib import Path

GIB = 2**30

#: Where Ray writes spilled objects when it is told to (``--object-spilling-directory``).
SPILL_DIR_ENV = "RAY_object_spilling_directory"


def _node_used_bytes() -> int:
    """Memory used on this node: ``MemTotal - MemAvailable``, in bytes."""
    values = {}
    with open("/proc/meminfo") as meminfo:
        for line in meminfo:
            key, _, rest = line.partition(":")
            if key in ("MemTotal", "MemAvailable"):
                values[key] = int(rest.split()[0]) * 1024
    return values["MemTotal"] - values["MemAvailable"]


def _object_store_bytes() -> int | None:
    """Bytes of the Ray object store in use, cluster-wide (total - available).

    Ray accounts for the object store as a resource, so the used part is
    ``cluster_resources()["object_store_memory"]`` minus the available part.
    Returns ``None`` until the analytics process is connected to the cluster:
    calling a Ray API before that would auto-initialise a *local* cluster here.
    """
    try:
        import ray
    except ImportError:
        return None

    if not ray.is_initialized():
        return None
    total = ray.cluster_resources().get("object_store_memory")
    if total is None:
        return None
    free = ray.available_resources().get("object_store_memory") or 0
    return max(int(total) - int(free), 0)


def _ray_temp_dir() -> Path:
    """Ray's temp dir, the parent of the session directories."""
    configured = os.environ.get("RAY_TMPDIR")
    if configured:
        return Path(configured)
    try:  # ray >= 2.4x
        from ray._common.utils import get_ray_temp_dir
    except ImportError:  # older layouts
        try:
            from ray._private.utils import get_ray_temp_dir
        except ImportError:  # no ray on this machine
            return Path("/tmp/ray")
    return Path(get_ray_temp_dir())


def _spill_dirs() -> list[Path]:
    """Directories this node spills objects into.

    Ray spills into ``RAY_object_spilling_directory`` (``--object-spilling-directory``)
    when that is set, and into the session directory (``<temp dir>/session_*``)
    otherwise. The session directory is asked to the cluster first, because the
    analytics process may not have ``RAY_TMPDIR`` in its environment even when the
    raylets were started with ``--temp-dir``.
    """
    configured = os.environ.get(SPILL_DIR_ENV)
    if configured:
        return [Path(path) for path in configured.split(os.pathsep) if path]

    # Only the CURRENT session spills: the temp dir also holds the sessions of
    # previous runs on this node (and stale ones can be large), and
    # session_latest is a symlink to the current one.
    directories = []
    try:
        import ray

        session_dir = Path(ray._private.worker.global_worker.node.get_session_dir_path()).resolve()
        if session_dir.name.startswith("session_"):
            directories.append(session_dir)
    except Exception:
        pass
    if not directories:
        latest = _ray_temp_dir() / "session_latest"
        if latest.exists():  # symlink to the current session
            directories.append(latest.resolve())
        else:
            sessions = sorted(_ray_temp_dir().glob("session_*"))
            if sessions:
                directories.append(sessions[-1].resolve())
    return directories



def _spill_bytes() -> int:
    """Bytes of objects spilled to disk on this node.

    Only the regular files at the top of the spill directory are counted. The
    session directory doubles as the default spill directory, and it also holds
    ``logs/``, ``sockets/`` and ``raylet/``, which are not spills; the spilled
    objects themselves are written directly in the directory.
    """
    total = 0
    for directory in _spill_dirs():
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    try:
                        if entry.is_file(follow_symlinks=False):
                            total += entry.stat(follow_symlinks=False).st_size
                    except OSError:
                        continue
        except OSError:
            continue
    return total


MEASURES = {
    "object_store": _object_store_bytes,
    "spilled": _spill_bytes,
    "node": _node_used_bytes,
}


class RayMemorySampler:
    """Sample deisa-ray memory usage every ``interval`` seconds.

    Mirrors :class:`distributed.diagnostics.MemorySampler`: ``sample`` is a context
    manager, the samples land in ``self.samples[label]`` as ``(timestamp, bytes)``
    pairs when the context exits, and ``to_pandas`` / ``plot`` read them back.

    Usage::

        sampler = RayMemorySampler()
        with sampler.sample("all_callbacks", measure="object_store"):
            ...
        sampler.plot()
    """

    samples: dict[str, list[tuple[float, int]]]

    def __init__(self) -> None:
        self.samples = {}
        self._last_error: str | None = None

    @contextlib.contextmanager
    def sample(self, label: str | None = None, *, client=None, measure: str = "object_store", interval: float = 0.5):
        """Record ``measure`` every ``interval`` seconds for the duration of the block.

        ``client`` is accepted for signature compatibility with distributed's
        ``MemorySampler`` and is unused: the Ray cluster is reached through the
        global Ray context.
        """
        try:
            reader = MEASURES[measure]
        except KeyError:
            raise ValueError(f"measure must be one of {sorted(MEASURES)}, got {measure!r}") from None

        label = label or measure
        samples: list[tuple[float, int]] = []
        stop = threading.Event()

        def loop() -> None:
            while not stop.is_set():
                try:
                    value = reader()
                except Exception as error:  # never break the analytics
                    message = repr(error)
                    if message != self._last_error:
                        self._last_error = message
                        print(f"[memory] {measure} sampling failed: {message}", flush=True)
                else:
                    if value is not None:
                        samples.append((time.time(), int(value)))
                stop.wait(interval)

        thread = threading.Thread(target=loop, name=f"ray-memory-{label}", daemon=True)
        thread.start()
        try:
            yield self
        finally:
            stop.set()
            thread.join(timeout=max(2 * interval, 1.0))
            self.samples[label] = samples

    def to_pandas(self, *, align: bool = False):
        """Return the samples as a DataFrame, one column per label, indexed by time."""
        import pandas as pd

        columns = {}
        for label, series in self.samples.items():
            if not series:
                continue
            frame = pd.DataFrame(series, columns=["time", "bytes"]).set_index("time")["bytes"]
            frame.index = pd.to_datetime(frame.index, unit="s")
            frame.name = label
            if align and len(frame):
                frame.index -= frame.index[0]
            columns[label] = frame[~frame.index.duplicated()]
        return pd.DataFrame(columns)

    def plot(self, *, align: bool = False, **kwargs):
        """Plot the samples collected so far, in GiB (same signature as distributed's)."""
        frame = self.to_pandas(align=align)
        if frame.empty:
            return None
        resampled = frame.resample("1s").nearest() / GIB
        if len(resampled) == 1:
            resampled = frame.resample("1ms").nearest() / GIB
        return resampled.plot(xlabel="time", ylabel="Ray memory (GiB)", **kwargs)

