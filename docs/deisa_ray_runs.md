# Running GYSELA with DEISA In-Situ Analytics: Dask, Ray and Ray + Partitioning

This document explains:

- how to build and launch `gys_deisa_bench` with the three supported DEISA backends;
- what the `deisa-ray` `asynch-callbacks` branch changes;
- how the result directories are organised;
- where the Gantt charts are and how to read/regenerate them;
- how to use `iops report` to produce the HTML report and how to use the CSV for your own plots.

The reference checkout is:

```text
/home/hstrappa/gysela/gysela-mini-app_insitu
```

The reference deisa-ray branch is:

```text
https://github.com/deisa-project/deisa-ray.git@asynch-callbacks
version 0.2.0
commit 519257734c1b79bb75b14d0e81bf41a9b59fce11
```

---

## 1. What Runs Where

The mini-app is a 2D2V Vlasov–Poisson code. Its main array is

```text
fdistribu[species, x, y, vx, vy]
```

The simulation is C++/PDI. The in-situ analytics are Python, connected through the PDI `pycall` plugin.

| Component | File / executable | Role |
|---|---|---|
| Simulation | `build/simulations/deisa_bench/gys_deisa_bench` | Runs the GYSELA mini-app |
| GYSELA config | `simulations/deisa_bench/params/params_landau_damping.yaml` | Mesh, species, time step, number of iterations |
| PDI config without analytics | `simulations/deisa_bench/params/pdi_out.yaml` | Only PDI setup / restart input |
| PDI config with analytics | `simulations/deisa_bench/params/pdi_out_diags.yaml` | Creates the DEISA bridge and sends arrays |
| Analytics | `processing/diagnostics.py` | Fluid moments, derivatives, hyperblock derivative, checkpoint, PCA |
| Dask launcher | `simulations/deisa_bench/deisa-dask_launch_script.sh` | Starts a Dask scheduler/workers + analytics + simulation |
| Ray launcher | `simulations/deisa_bench/deisa-ray_launch_script.sh` | Starts a Ray head/workers + analytics + simulation |
| IOPS campaign | `benchmark/insitu_iops.yaml` | Sweeps Dask, Ray and Ray + partitioning |
| IOPS campaign, Dask-only | `benchmark/iops_isav.yaml` | Older Dask-oriented campaign |
| IOPS campaign, Ray-only | `benchmark/iops_ray.yaml` | Older Ray-only campaign |

### 1.1 The three modes

| Mode | `DEISA_VERSION` | Dask scheduler | Ray | Partitioning |
|---|---|---|---|---|
| Deisa-Dask | `dask` | `dask scheduler` + `dask worker` | no | n/a |
| Deisa-Ray | `ray` | Dask-on-Ray `ray_dask_get` | yes | no |
| Deisa-Ray + partitioning | `ray` | `deisa_ray_get` from deisa-ray | yes | yes |

The important environment variable is:

```bash
export DEISA_VERSION=dask     # or: ray
```

It must be set consistently in:

- the simulation process, because the PDI `pycall` plugin imports `deisa.dask` or `deisa.ray` in its `Init` event;
- the analytics process, because `processing/diagnostics.py` imports the matching backend.

In the IOPS launcher, `DEISA_VERSION` is exported once before both processes are started, so this is automatic.

For Ray + partitioning, additionally set:

```bash
export DEISA_DISTRIBUTED_SCHEDULING=1
```

This variable is read once, when the `Deisa` object is constructed in `processing/diagnostics.py`.

---

## 2. Repository Layout

The relevant part of the repository is:

```text
gysela-mini-app_insitu/
├── CMakeLists.txt
├── installer.sh
├── pyproject.toml
├── build/                                  # CMake build directory
│   └── simulations/deisa_bench/gys_deisa_bench
├── simulations/
│   └── deisa_bench/
│       ├── CMakeLists.txt
│       ├── deisa-dask_launch_script.sh
│       ├── deisa-ray_launch_script.sh
│       ├── README.md
│       └── params/
│           ├── params_landau_damping.yaml
│           ├── params_two_stream.yaml
│           ├── pdi_out.yaml
│           └── pdi_out_diags.yaml
├── processing/
│   ├── diagnostics.py                      # DEISA callbacks
│   ├── moments.py                          # fluid moments
│   ├── finite_differences.py               # 5th-order time derivative
│   ├── hyperblock.py                       # 4D hyperblock selection
│   ├── pca_slab.py                         # PCA slab selection
│   ├── per_chunk_netcdf.py                 # one HDF5 file per chunk
│   ├── ray_memory_sampler.py               # Ray memory sampler
│   └── utils/
│       ├── plot_gantt.py                   # callback-level Gantt
│       └── plot_task_gantt.py              # Dask/Ray task-level Gantt
├── benchmark/
│   ├── insitu_iops.yaml                    # current 3-mode campaign
│   ├── iops_isav.yaml                      # older Dask campaign
│   └── iops_ray.yaml                       # older Ray campaign
└── toolchains/
    └── adastra/
        ├── mi250/
        │   ├── environment.sh
        │   └── toolchain.cmake
        └── genoa/
            └── environment.sh
```

---

## 3. Build and Python Environment

### 3.1 Clone and submodules

```bash
git clone <repo-url>
cd gysela-mini-app_insitu
git submodule update --init --recursive
```

### 3.2 Source the MI250 toolchain

```bash
source toolchains/adastra/mi250/environment.sh
```

This loads the Spack environment containing MPI, PDI, DDC, Kokkos, HDF5 and the Python stack.

### 3.3 Create/activate the Python virtual environment

The repository scripts expect `.gys_env` by default:

```bash
python -m venv .gys_env
source .gys_env/bin/activate
python -m pip install -e ".[dev]"
```

If your environment is called `.gys`, which is what the installation instructions in your setup use, either:

```bash
source .gys/bin/activate
```

and adapt the scripts, or simply create a symlink:

```bash
ln -s .gys .gys_env
```

The launch scripts have these defaults:

- `deisa-dask_launch_script.sh`: hard-codes `.gys_env/bin/activate`;
- `deisa-ray_launch_script.sh`: `VENV_ACTIVATE=${BASE_DIR}/.gys_env/bin/activate`, overridable;
- `benchmark/insitu_iops.yaml`: hard-codes `.gys_env/bin/activate`.

So the symlink is the least invasive option if your environment is `.gys`.

### 3.4 Build

```bash
cmake -S . -B build \
  -DCMAKE_TOOLCHAIN_FILE=toolchains/adastra/mi250/toolchain.cmake
cmake --build build -j 8
```

Or use the installer:

```bash
./installer.sh adastra/mi250
```

The executable is:

```text
build/simulations/deisa_bench/gys_deisa_bench
```

It takes exactly two arguments:

```bash
gys_deisa_bench <gysela_config.yaml> <pdi_config.yaml>
```

### 3.5 IOPS

`iops-benchmark` is already a dependency in `pyproject.toml`, so `pip install -e ".[dev]"` should install it. Verify:

```bash
iops --version
```

If not:

```bash
python -m pip install "iops-benchmark[bayesian]"
```

---

## 4. Installing the `asynch-callbacks` deisa-ray Branch

The Spack environment currently contains `py-deisa-ray`. That older package can shadow the pip-installed branch. The installation procedure is therefore:

### 4.1 Remove `py-deisa-ray` from the Spack load list

Edit:

```text
toolchains/adastra/mi250/environment.sh
```

and remove the line:

```bash
        py-deisa-ray \
```

In the current file this is line 61, inside the `spack load` block.

Keep:

```bash
        py-deisa-dask \
```

if you still want to run the Dask backend. Do the same in `toolchains/adastra/genoa/environment.sh` if you also use the Genoa partition.

### 4.2 Install the branch in the active virtual environment

```bash
source toolchains/adastra/mi250/environment.sh
source .gys_env/bin/activate        # or: source .gys/bin/activate

python -m pip install --upgrade --force-reinstall \
  "git+https://github.com/deisa-project/deisa-ray.git@asynch-callbacks"
```

The command from your setup is:

```bash
pip install git+https://github.com/deisa-project/deisa-ray.git@asynch-callbacks
```

Using `python -m pip` is slightly safer because it guarantees that the installation goes into the active environment.

### 4.3 Verify that the correct version is imported

```bash
python - <<'PY'
import importlib.metadata as md
import deisa.ray

print("deisa-ray version:", md.version("deisa-ray"))
print("deisa.ray path   :", deisa.ray.__file__)
PY
```

Expected:

```text
deisa-ray version: 0.2.0
deisa.ray path   : .../.gys_env/lib/python3.13/site-packages/deisa/ray/__init__.py
```

The path must be under the virtual environment, not under the Spack view.

If the path is still a Spack path:

```bash
python -m pip uninstall -y deisa-ray
python -m pip install --force-reinstall \
  "git+https://github.com/deisa-project/deisa-ray.git@asynch-callbacks"
```

Then check that `py-deisa-ray` is really absent from the `spack load` list and inspect `PYTHONPATH`:

```bash
echo "$PYTHONPATH" | tr ':' '\n'
```

The Spack view must not appear before the virtual environment for the `deisa` package.

### 4.4 Notes on `distributed`

`deisa-ray` documentation warns against using `dask.distributed` alongside the Ray backend. The repository `pyproject.toml` still installs:

```text
distributed==2025.5.0
```

because `processing/diagnostics.py` imports it in Dask mode. This is fine as long as you do not create or use a `distributed.Client` in Ray mode. In `diagnostics.py`, the import is inside:

```python
elif DEISA_VERSION == "dask":
    from distributed import performance_report
    from distributed.diagnostics import MemorySampler
```

so it is not imported when `DEISA_VERSION=ray`.

### 4.5 Optional: Ray dashboard dependencies

The `asynch-callbacks` branch discovers the Ray head through the GCS node table (`ray.nodes()` and the `node:__internal_head__` resource), so it no longer requires the dashboard state API. The old `0.1.7` package used the dashboard at `http://<head>:8265`.

If you still want the dashboard:

```bash
python -m pip install "ray[default]>=2.48"
```

---

## 5. The `asynch-callbacks` Branch: What It Changes

### 5.1 New asynchronous callback runtime

The branch commit is:

```text
Run analytics callbacks asynchronously on an asyncio loop
```

In `deisa/ray/window_handler.py`, `Deisa.execute_callbacks()`:

1. creates an asyncio event loop;
2. receives arrays from the Ray head actor;
3. for every eligible callback, creates an `asyncio.Task`;
4. runs the user callback in a worker thread with `asyncio.to_thread`;
5. keeps receiving later timesteps while callbacks are still running;
6. snapshots the callback windows at dispatch time, so a callback never observes a window sliding underneath it;
7. waits for all in-flight callbacks before returning.

Consequences:

- A slow checkpoint does not block the fluid moments callback.
- The fluid moments callback, hyperblock callback, PCA callback and checkpoint callback can overlap.
- This is the same asynchronous behaviour that the Dask backend already provides, so `processing/diagnostics.py` can use plain blocking callback functions for both backends.
- Memory can grow if the analytics lag behind the simulation. There is no enforced back-pressure: `max_simulation_ahead` is recorded by the head actor but not used to throttle.
- The simulation waits for the analytics only at the end. In `pdi_out_diags.yaml`, the simulation waits up to `ANALYTICS_TIMEOUT = 300` seconds for the `analytics_done` feedback value before exiting.

### 5.2 New head-node discovery

The branch finds the head node through:

```python
ray.nodes()
node["Resources"]["node:__internal_head__"]
```

This avoids the optional `ray[default]` dashboard dependencies. The old `0.1.7` code used the Ray dashboard state API at port 8265.

### 5.3 Ray + partitioning

The branch provides a second Dask scheduler:

```python
from deisa.ray._scheduler import deisa_ray_get
```

When `DEISA_DISTRIBUTED_SCHEDULING=1`, `Deisa` configures Dask with:

```python
dask.config.set(scheduler=deisa_ray_get, dataframe__shuffle__method="tasks")
```

instead of the standard Dask-on-Ray scheduler:

```python
dask.config.set(scheduler=ray_dask_get, dataframe__shuffle__method="tasks")
```

### 5.4 Architecture of the partitioned scheduler

- `HeadNodeActor`
  - one per Ray cluster;
  - scheduled on the Ray head node;
  - collects chunk ownership metadata;
  - assembles the global Dask array for each timestep;
  - stores feedback values published by `Deisa.set`;
  - provides `get_next_array` to the analytics receive loop.

- `SchedulingActor`
  - one detached actor per Ray node that runs simulation bridges;
  - collects chunks produced by the MPI ranks on its node;
  - registers its chunks with the head actor;
  - executes the subgraph assigned to it when distributed scheduling is enabled;
  - uses `num_cpus=0`, so it does not consume CPU resources;
  - uses a huge `max_concurrency` because it is an async coordination actor.

When `deisa_ray_get` is used:

1. it retrieves the scheduling-actor map from the head actor;
2. it partitions the Dask graph across those actors;
3. chunk-producing tasks are pinned to the actor that owns the chunk data;
4. other tasks are assigned by the chosen strategy;
5. cross-actor dependencies become `ScheduledByOtherActor` markers;
6. dependency-free literals are replicated into each consumer subgraph;
7. each subgraph is submitted to its actor;
8. the requested keys are collected from the owning actors.

The two partitioning strategies are:

| Strategy | Selection | Behaviour |
|---|---|---|
| `greedy` | default | Follows dependencies: a task goes to the actor used most often by its dependencies, favouring locality |
| `random` | `deisa_ray_partitioning_strategy="random"` | Spreads tasks across actors, better load balancing but more cross-actor traffic |

Example of selecting the strategy explicitly:

```python
result = array.sum().compute(deisa_ray_partitioning_strategy="random")
```

The current `processing/diagnostics.py` does not expose this switch; it uses the default `greedy` strategy. The important switch for the full campaign is `DEISA_DISTRIBUTED_SCHEDULING=1`.

### 5.5 What the branch does not do

- It does not enforce `max_simulation_ahead`.
- It does not provide distributed-array feedback from analytics to the simulation; only small Python objects through `Deisa.set` / `Bridge.get`.
- It expects CPU `numpy.ndarray` inputs to `Bridge.send`.
- It must not be mixed with an active `dask.distributed` client.

---

## 6. Running the Simulation

### 6.1 Without analytics

```bash
srun -n 4 build/simulations/deisa_bench/gys_deisa_bench \
  simulations/deisa_bench/params/params_landau_damping.yaml \
  simulations/deisa_bench/params/pdi_out.yaml
```

No DEISA, no Dask, no Ray, no analytics output directories.

### 6.2 Deisa-Dask

#### 6.2.1 Standalone launcher

```bash
cd simulations/deisa_bench

./deisa-dask_launch_script.sh \
  [SIMU_NODES] \
  [DASK_WORKERS] \
  [GYSELA_PARAMS] \
  [PDI_CONFIG] \
  [ANALYTICS_FILE]
```

Defaults:

```text
SIMU_NODES     = 1
DASK_WORKERS   = 1
GYSELA_PARAMS  = params/params_landau_damping.yaml
PDI_CONFIG     = params/pdi_out_diags.yaml
ANALYTICS_FILE = <repo_root>/processing/diagnostics.py
```

Example:

```bash
./deisa-dask_launch_script.sh \
  1 1 \
  params/params_landau_damping.yaml \
  params/pdi_out_diags.yaml
```

What the script does:

1. Detects the site:
   - Adastra if `scontrol show config` contains `adastra`;
   - otherwise Persee;
2. sources `toolchains/<site>/<arch>/environment.sh`;
3. adds the Spack PDI site-packages and the repository root to `PYTHONPATH`;
4. activates `.gys_env`;
5. removes `LUA_PATH` and `LUA_CPATH`;
6. starts:

```bash
dask scheduler --scheduler-file=scheduler.json
```

7. waits for `scheduler.json`;
8. exports:

```bash
export DEISA_DASK_SCHEDULER_ADDRESS=$(jq -r '.["address"]' scheduler.json)
```

9. starts:

```bash
dask worker \
  --nworkers ${DASK_WORKERS} \
  --local-directory /tmp \
  --scheduler-file=scheduler.json
```

10. starts the analytics:

```bash
python3 processing/diagnostics.py
```

with `DEISA_VERSION` defaulting to `dask`;

11. starts the simulation:

```bash
srun -n ${SIMU_NODES} \
  build/simulations/deisa_bench/gys_deisa_bench \
  params/params_landau_damping.yaml \
  params/pdi_out_diags.yaml
```

Important caveats:

- `SIMU_NODES` is passed to `srun -n`, so it is a number of MPI tasks, not a number of Slurm nodes.
- The script selects `adastra/genoa` on Adastra, not `adastra/mi250`. For MI250, prefer the IOPS campaign or adapt `SITE`/`ARCH`.
- The scheduler file is written at the repository root:

```text
<repo_root>/scheduler.json
```

- The analytics writes its outputs in the current working directory, which the script sets to:

```text
simulations/deisa_bench/
```

- `jq` must be available.

#### 6.2.2 IOPS campaign

The current all-in-one campaign is:

```text
benchmark/insitu_iops.yaml
```

Run it from the `benchmark/` directory, because the script computes `BASE_DIR` as five levels above `execution_dir`:

```bash
cd benchmark

iops run insitu_iops.yaml --machine adastra-mi250 --dry-run
iops run insitu_iops.yaml --machine adastra-mi250
```

The machine override is necessary because the top-level executor is `local`, while `adastra-mi250` sets `executor: "slurm"`.

The default sweep is:

```yaml
deisa_mode:
  type: str
  sweep:
    mode: list
    values: ["dask", "ray-0", "ray-1"]
```

This creates three executions for the same simulation resource set:

| `deisa_mode` | `DEISA_VERSION` | `DEISA_DISTRIBUTED_SCHEDULING` |
|---|---|---|
| `dask` | `dask` | n/a |
| `ray-0` | `ray` | `0` |
| `ray-1` | `ray` | `1` |

To run only Dask, edit the values to:

```yaml
values: ["dask"]
```

To run only Ray + partitioning:

```yaml
values: ["ray-1"]
```

The Dask branch of the IOPS script uses, on MI250:

- 8 MPI ranks per node, one per GCD;
- 8 anchor CPUs, one per GCD: `0, 8, 16, 24, 32, 40, 48, 56`;
- on the scheduler node:
  - 7 CPUs for the Dask scheduler;
  - 42 CPUs for the scheduler-node Dask worker;
  - 7 CPUs for the analytics;
- on the other nodes:
  - 56 CPUs for the Dask worker;
- one Dask worker process per node;
- the simulation runs on every node at the same time.

On Genoa, the machine override changes the worker layout to 8 workers per node, one per NUMA domain, with 6 threads per worker.

### 6.3 Deisa-Ray

#### 6.3.1 Standalone launcher

`deisa-ray_launch_script.sh` is a Slurm batch script. It contains:

```bash
#SBATCH --job-name=gys_deisa_ray
#SBATCH --nodes=2
#SBATCH --time=00:07:00
#SBATCH --constraint="MI250"
#SBATCH --account=gen2224
#SBATCH --exclusive
```

Submit it with:

```bash
cd simulations/deisa_bench

RAY_CPUS=48 RAY_WORKER_CPUS=56 EXECUTION_DIR=$PWD \
  sbatch deisa-ray_launch_script.sh
```

Or override the Slurm directives on the command line:

```bash
sbatch --nodes=4 --time=00:30:00 --account=gen2224 \
  deisa-ray_launch_script.sh
```

Useful environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `BASE_DIR` | repo root | Repository root |
| `TOOLCHAIN_ENV` | `toolchains/adastra/mi250/environment.sh` | Toolchain to source |
| `VENV_ACTIVATE` | `.gys_env/bin/activate` | Virtual environment |
| `GYS_DEISA_BENCH_BIN` | `build/simulations/deisa_bench/gys_deisa_bench` | Simulation binary |
| `ANALYTICS_SCRIPT` | `processing/diagnostics.py` | Analytics script |
| `PDI_CONFIG` | `params/pdi_out_diags.yaml` | PDI config |
| `GYS_CONF` | `params/params_landau_damping.yaml` | GYSELA config |
| `EXECUTION_DIR` | `SLURM_SUBMIT_DIR` | Base directory for the job folder |
| `LOG_DIR` | `<EXECUTION_DIR>/job_<id>_deisa-ray` | Job folder |
| `RAY_CPUS` | `48` | CPUs advertised on the Ray head |
| `RAY_WORKER_CPUS` | `56` | CPUs advertised on Ray worker nodes |

The script:

1. creates:

```text
<EXECUTION_DIR>/job_<SLURM_JOB_ID>_deisa-ray/
```

2. moves the Slurm bootstrap log into it:

```text
slurm.log
```

3. redirects the script trace into:

```text
job.log
```

4. writes the per-rank GPU/CPU binding script:

```text
mi250_gpu_binding.sh
```

5. starts the Ray head on node 0 with:

```bash
ray start --head \
  --node-ip-address=<head-ip> \
  --port=6379 \
  --num-cpus=${RAY_CPUS} \
  --disable-usage-stats \
  --block
```

6. waits for port 6379;
7. optionally waits for the dashboard port 8265; the new branch does not need it;
8. starts Ray workers on nodes 1..N-1:

```bash
ray start --address=<head-ip>:6379 \
  --node-ip-address=<node-ip> \
  --num-cpus=${RAY_WORKER_CPUS} \
  --disable-usage-stats \
  --block
```

9. starts the analytics pinned to `ANALYTICS_CPUS`:

```bash
DEISA_DISTRIBUTED_SCHEDULING=1 \
  numactl --physcpubind="${ANALYTICS_CPU_SET}" \
  python3 processing/diagnostics.py
```

10. starts the simulation on all nodes:

```bash
srun -N ${SIMU_NODES} -n ${SIMU_RANKS} \
  --ntasks-per-node=8 \
  --cpu-bind=none --mem-bind=none --mem=0 --overlap -r 0 \
  mi250_gpu_binding.sh \
  gys_deisa_bench ${GYS_CONF} ${PDI_CONFIG}
```

Resource layout per MI250 node:

- 64 CPU cores, 8 GCDs;
- 8 CPUs for the simulation, one per GCD;
- 56 CPUs for Ray + analytics;
- on the head node:
  - 48 CPUs for Ray;
  - 8 CPUs for analytics;
- on worker nodes:
  - all 56 CPUs for Ray;
- the Ray head node is also a normal worker node: `ray start --head` starts a raylet there, so no second `ray start` is launched on node 0.

The script currently sets:

```bash
export DEISA_VERSION=ray
export GYS_DIAG_MODE=1
export DEISA_DISTRIBUTED_SCHEDULING=1
```

So this standalone script runs Ray + partitioning by default. For plain Ray without partitioning, change the last assignment to `0`.

#### 6.3.2 IOPS campaign

The same campaign exposes the two Ray variants:

```yaml
deisa_mode:
  values: ["dask", "ray-0", "ray-1"]
```

- `ray-0` -> `DEISA_VERSION=ray`, `DEISA_DISTRIBUTED_SCHEDULING=0`;
- `ray-1` -> `DEISA_VERSION=ray`, `DEISA_DISTRIBUTED_SCHEDULING=1`.

The IOPS Ray branch also:

- starts the Ray head and workers as above;
- warms up the Ray worker pool before the analytics submits its first Dask graph;
- starts the analytics with the distributed-scheduling flag scoped to that process only;
- runs the simulation after the analytics;
- runs both Gantt scripts at the end.

### 6.4 Ray + Partitioning

To enable partitioning:

```bash
export DEISA_VERSION=ray
export DEISA_DISTRIBUTED_SCHEDULING=1
```

or use `deisa_mode=ray-1` in `benchmark/insitu_iops.yaml`.

What changes:

- `Deisa` selects `deisa_ray_get` instead of `ray_dask_get`;
- the Dask graph is split across the per-node `SchedulingActor`s;
- chunk tasks stay on the node that owns the data;
- reduction, arithmetic, rechunk and write tasks are assigned by the partitioning strategy;
- cross-node dependencies are fetched lazily through `get_value`;
- the `ray_tasks/*.csv` and `ray-timeline.json` artifacts show the resulting cross-node traffic.

How to verify that partitioning is active:

```bash
grep "DEISA_DISTRIBUTED_SCHEDULING" <job_dir>/analytics.log
```

The IOPS launcher writes a line such as:

```text
[analytics] DEISA_DISTRIBUTED_SCHEDULING=1
```

You can also inspect the Ray cluster during the run:

```bash
ray status --address=<head-ip>:6379
```

and the Ray dashboard, if installed:

```text
http://<head-ip>:8265
```

Partitioning choice is fixed when `Deisa()` is constructed. Changing the environment variable later in the same process has no effect.

---

## 7. Data Flow and Analytics

### 7.1 PDI bridge

`pdi_out_diags.yaml` contains a `pycall` plugin with these events:

| PDI event | What happens |
|---|---|
| `Init` | Imports `deisa.dask.Bridge` or `deisa.ray.Bridge`; defines `share_with_analytics` |
| `InitBridge` | Builds `arrays_metadata` for `fdistribu`, `fdistribu_hyperblock`, `fdistribu_pca`, meshes, `deltat`, `checkpoint_trigger`; creates the `Bridge` |
| `iteration` | Every `nbiter_diag` steps, sends `fdistribu`, hyperblock, meshes, checkpoint trigger; every `nbiter_pca` steps, sends the PCA slab |
| `last_iteration` | Sends the final diagnostic step |
| `EndSimulation` | Calls `bridge.close`, prints `[gantt] end time=...`, waits for `analytics_done` in Ray mode |

The simulation prints one line per timestep:

```text
[gantt] timestep=<n> time=<epoch seconds>
```

The analytics prints one line per callback invocation:

```text
[gantt] <callback_name> iter=<n> start=<epoch> end=<epoch>
```

Those lines are the input of the callback-level Gantt.

### 7.2 Shared arrays

| Array | Sent by | Shape |
|---|---|---|
| `fdistribu` | every MPI rank, every diagnostic step | local `(species, x, y, vx, vy)` chunk |
| `fdistribu_hyperblock` | only ranks holding part of the hyperblock | 4D `(x, y, vx, vy)` block |
| `fdistribu_pca` | only ranks holding part of the vx slab | 5D slab with full x/y/vx subset |
| `deltat` | rank 0 | scalar |
| `MeshX`, `MeshY`, `MeshVx`, `MeshVy` | rank 0 | 1D meshes |
| `checkpoint_trigger` | rank 0 | scalar trigger |
| `checkpoint_write_pending` | exposed by PDI | 0/1 |
| `checkpoint_write_done` | set by analytics | feedback |
| `analytics_done` | set by analytics at the end | feedback |

### 7.3 Callbacks

| Callback | Registration | Output |
|---|---|---|
| `compute_fluid_moments` | `fdistribu`, `deltat`, meshes | `fluid_moments/*.h5` |
| `write_moments_derivative` | triggered from the moments window | `fluid_moments_dt/*.h5` |
| `write_hyperblock_derivative` | `Window("fdistribu_hyperblock", 6)` | `hyperblock_dfdt/*.h5` |
| `write_checkpoint` | `fdistribu`, `checkpoint_trigger` | `checkpoint/*.h5` |
| `mergeable_pca` | `fdistribu_pca` | print only / PCA summary |

The five-point time derivative uses six diagnostic steps and evaluates the derivative at the 4th one:

```text
FD_POINTS = 6
FD_TARGET_INDEX = 3
```

Therefore:

- the first 3 diagnostic steps have no derivative output;
- the last 2 diagnostic steps have no derivative output;
- the file attributes `derivative_iters` and `derivative_order` record the stencil.

### 7.4 Checkpoint protocol

At every diagnostic step, the PDI pycall checks `checkpoint_write_pending`:

- `1`: the previous checkpoint is still being written. The pycall calls `bridge.get("checkpoint_write_done", timestep=checkpoint_iter)` and clears the flag when the acknowledgement arrives.
- `0`: the pycall sends `checkpoint_trigger` with the current `fdistribu`, then sets the flag to `1`.

The `write_checkpoint` callback writes the data and calls:

```python
deisa.set("checkpoint_write_done", 1, iteration)
```

even if the write failed, so the simulation keeps launching checkpoints.

Checkpoints therefore run back to back, at diagnostic steps, without blocking the simulation.

---

## 8. Result Directory Structure

There are two families of layouts:

1. the IOPS layout, where every execution is isolated under a run directory;
2. the standalone launcher layout, where the job folder is created by the shell script.

### 8.1 IOPS layout

A current IOPS run looks like this (observed with IOPS 3.5.x):

```text
benchmark/
└── run_001/
    ├── __iops_config.yaml
    ├── __iops_index.json
    ├── __iops_run_metadata.json
    ├── __iops_status_rollup.json
    ├── report_config.yaml
    ├── analysis_report.html
    ├── results_gys_compress.csv
    └── runs/
        ├── exec_0001/                         # deisa_mode = dask
        │   ├── __iops_params.json
        │   └── repetition_001/
        │       ├── gys_compress.yaml
        │       ├── mi250_gpu_binding.sh
        │       ├── run_gys_compress_IOPS_benchmark.sh
        │       ├── __iops_atexit_sysinfo.sh
        │       ├── __iops_exit_handler.sh
        │       ├── __iops_status.json
        │       ├── slurm-<jobid>.log
        │       ├── slurm.log                 # merged sim.log + analytics.log for the parser
        │       └── job_<jobid>_deisa/
        │           ├── job.log
        │           ├── scheduler.log
        │           ├── dask-sched-worker.log
        │           ├── dask-worker.log
        │           ├── analytics.log
        │           ├── sim.log
        │           ├── slurm.log             # Slurm bootstrap log
        │           ├── dask-report.html
        │           ├── memory_samples.csv
        │           ├── memory_spilled_samples.csv
        │           ├── mem_consumption_analytics.png
        │           ├── spilled_mem_analytics.png
        │           ├── callback_gantt.png
        │           ├── task_gantt.png
        │           ├── gantt.log
        │           ├── fluid_moments/
        │           ├── fluid_moments_dt/
        │           ├── hyperblock_dfdt/
        │           └── checkpoint/
        ├── exec_0002/                         # deisa_mode = ray-0
        │   ├── __iops_params.json
        │   └── repetition_001/
        │       └── job_<jobid>_deisa/
        │           ├── job.log
        │           ├── ray-head.log
        │           ├── ray-worker.log
        │           ├── analytics.log
        │           ├── sim.log
        │           ├── slurm.log
        │           ├── ray_tasks/
        │           │   └── <host>-<pid>.csv
        │           ├── ray-timeline.json
        │           ├── memory_samples.csv
        │           ├── memory_spilled_samples.csv
        │           ├── mem_consumption_analytics.png
        │           ├── spilled_mem_analytics.png
        │           ├── callback_gantt.png
        │           ├── task_gantt.png
        │           ├── gantt.log
        │           ├── fluid_moments/
        │           ├── fluid_moments_dt/
        │           ├── hyperblock_dfdt/
        │           └── checkpoint/
        └── exec_0003/                         # deisa_mode = ray-1
            └── repetition_001/
                └── job_<jobid>_deisa/
                    └── ...
```

Important details:

- The `runs/exec_*/repetition_*` level is the IOPS execution level. Older IOPS documentation may show `run_001/exec_0001/`, but the current layout observed in this repository is `run_001/runs/exec_0001/`.
- The job folder is named `job_<SLURM_JOB_ID>_deisa` for both Dask and Ray in `benchmark/insitu_iops.yaml`.
- The standalone `deisa-ray_launch_script.sh` uses `job_<SLURM_JOB_ID>_deisa-ray`.
- There are two `slurm.log` files:
  - `<job_dir>/slurm.log`: the Slurm bootstrap log moved by the launcher;
  - `<repetition_dir>/slurm.log`: the concatenation of `sim.log` and `analytics.log`, used by the IOPS parser.
- The IOPS parser reads `gys_compress_output`, which is `{{ execution_dir }}/slurm.log` at the repetition level.

### 8.2 Standalone Deisa-Dask layout

The standalone Dask launcher does not create a job folder. It changes to:

```text
simulations/deisa_bench/
```

and starts the analytics there. Its outputs therefore land in:

```text
simulations/deisa_bench/
├── dask-report.html
├── memory_samples.csv
├── memory_spilled_samples.csv
├── mem_consumption_analytics.png
├── spilled_mem_analytics.png
├── fluid_moments/
├── fluid_moments_dt/
├── hyperblock_dfdt/
└── checkpoint/
```

The Dask scheduler file is written at the repository root:

```text
<repo_root>/scheduler.json
```

The scheduler, worker and analytics stdout/stderr go to the terminal or to the Slurm log of the shell that launched the script, because the script does not redirect them into per-job files.

### 8.3 Standalone Deisa-Ray layout

The standalone Ray launcher creates:

```text
<EXECUTION_DIR>/
└── job_<SLURM_JOB_ID>_deisa-ray/
    ├── job.log
    ├── ray-head.log
    ├── ray-worker.log
    ├── analytics.log
    ├── sim.log
    ├── slurm.log
    ├── mi250_gpu_binding.sh
    ├── ray_tasks/
    │   └── <host>-<pid>.csv
    ├── ray-timeline.json
    ├── memory_samples.csv
    ├── memory_spilled_samples.csv
    ├── mem_consumption_analytics.png
    ├── spilled_mem_analytics.png
    ├── callback_gantt.png
    ├── task_gantt.png
    ├── gantt.log
    ├── fluid_moments/
    ├── fluid_moments_dt/
    ├── hyperblock_dfdt/
    └── checkpoint/
```

The working directory of the job is the job folder, so the relative analytics outputs land there.

### 8.4 Analytics output files

#### `fluid_moments/`

Pattern:

```text
fluid_moments/fluid_moments_iter<NNNNN>.h5
```

Written every `Output.nbiter_diag` timesteps.

Contents:

- dimensions: `(species, x, y)`;
- variables: `n`, `ux`, `uy`, `T`;
- coordinates: `species`, `x`, `y`;
- attributes: `iter`, `time`.

Read with:

```python
import xarray as xr

ds = xr.open_dataset(
    "fluid_moments/fluid_moments_iter00020.h5",
    engine="h5netcdf",
)
print(ds)
print(ds.attrs)
```

#### `fluid_moments_dt/`

Pattern:

```text
fluid_moments_dt/dfluid_moments_dt_iter<NNNNN>.h5
```

Contents:

- dimensions: `(species, x, y)`;
- variables: `dn_dt`, `dux_dt`, `duy_dt`, `dT_dt`;
- attributes inherited from the target moments, plus:
  - `derivative_iters`;
  - `derivative_order`.

This file is produced only when the 6-step stencil is available. At the start and end of the run, it is absent for the first 3 and last 2 diagnostic steps.

#### `hyperblock_dfdt/`

Pattern:

```text
hyperblock_dfdt/dfdistribu_dt_iter<NNNNN>.h5
```

Contents:

- dimensions: `(x, y, vx, vy)`;
- variable: `dfdistribu_dt`;
- coordinates: `x`, `y`, `vx`, `vy`;
- attributes:
  - `iter`;
  - `time`;
  - `species`;
  - `derivative_iters`;
  - `derivative_order`.

#### `checkpoint/`

Pattern:

```text
checkpoint/fdistribu_iter<NNNNN>_c<i>-<j>-<k>-<l>-<m>.h5
```

Each file is one Dask chunk of `fdistribu`:

- dimensions: `(species, x, y, vx, vy)`;
- variable: `fdistribu`;
- attributes:
  - `iter`;
  - `time`;
  - `global_start`: start indices of this chunk in the global 5D array;
  - `chunk_index`: chunk location.

The file is written by the task that holds the chunk, so in Ray mode it is written on the Ray worker that owns the data.

To reconstruct a global array, iterate over the files, read `global_start` and `chunk_index`, and place each chunk into a global array.

#### Memory files

Both backends write, when the samplers are available:

```text
memory_samples.csv
memory_spilled_samples.csv
mem_consumption_analytics.png
spilled_mem_analytics.png
```

Dask uses `distributed.diagnostics.MemorySampler`, which measures worker process RSS. Ray uses `processing/ray_memory_sampler.py`, which measures:

- `object_store`: bytes in use in the Ray object store;
- `spilled`: bytes spilled to disk on the node;
- `node`: `MemTotal - MemAvailable`.

The two backends do not measure exactly the same quantity. Compare `process` (Dask RSS) with `object_store` (Ray) as “what the engine holds”, and compare `spilled` with `spilled`.

#### Backend-specific performance artifacts

| Backend | File | Purpose |
|---|---|---|
| Dask | `dask-report.html` | Dask performance report: task stream, worker profiles, bandwidth |
| Ray | `ray_tasks/<host>-<pid>.csv` | One CSV per Ray worker process, one row per Dask task |
| Ray | `ray-timeline.json` | Ray timeline, open in <https://ui.perfetto.dev> |

---

## 9. Gantt Charts and Performance Reports

### 9.1 Callback-level Gantt: `callback_gantt.png`

Generated by:

```text
processing/utils/plot_gantt.py
```

Inputs:

- `<job_dir>/sim.log`
  - lines `[gantt] timestep=<n> time=<epoch>`;
- `<job_dir>/analytics.log`
  - lines `[gantt] <callback> iter=<n> start=<epoch> end=<epoch>`.

Run manually:

```bash
python processing/utils/plot_gantt.py <job_dir> -o callback_gantt.png
```

Several jobs at once:

```bash
python processing/utils/plot_gantt.py \
  benchmark/run_001/runs/exec_0001/repetition_001/job_<id>_deisa \
  benchmark/run_001/runs/exec_0002/repetition_001/job_<id>_deisa \
  -o callback_gantt.png
```

The plot:

- x-axis: simulation timestep;
- y-axis: one row per callback type:
  - fluid moments;
  - moments derivative;
  - hyperblock;
  - checkpoint;
  - PCA;
- each bar goes from the callback start to its end;
- the number above a bar is the timestep of the data processed;
- successive calls alternate between two lanes so overlapping calls remain visible;
- bars shorter than `MIN_WIDTH` are widened so they stay visible;
- the dashed vertical line marks the end of the simulation.

The script also prints, per job:

```text
fluid moments   N calls, total seconds, finished at most X timesteps after its data
```

This is useful to detect:

- analytics lagging behind the simulation;
- callbacks overlapping;
- checkpoint writes taking longer than a diagnostic interval.

### 9.2 Task-level Gantt: `task_gantt.png`

Generated by:

```text
processing/utils/plot_task_gantt.py
```

Inputs:

- Dask: `<job_dir>/dask-report.html`, using the embedded task stream;
- Ray: `<job_dir>/ray-timeline.json`.

Run manually:

```bash
python processing/utils/plot_task_gantt.py <job_dir> -o task_gantt.png
```

The plot:

- one row per Dask worker thread (Dask backend);
- one row per Ray worker process (Ray backend);
- x-axis: time since the first task, in seconds;
- task colours by kind:
  - checkpoint write;
  - moments/hyperblock write;
  - PCA;
  - reductions;
  - transfer;
  - rechunk;
  - arithmetic;
  - moments gathering;
  - bridge data;
  - other.

The script ignores Ray warm-up tasks. It is the best view of:

- whether checkpoint writes are spread across workers;
- how much data movement crosses Ray nodes;
- whether PCA or reduction tasks dominate;
- whether one worker is overloaded.

### 9.3 Where the Gantt files are

In the IOPS run:

```text
benchmark/run_001/runs/exec_0001/repetition_001/job_<id>_deisa/callback_gantt.png
benchmark/run_001/runs/exec_0001/repetition_001/job_<id>_deisa/task_gantt.png
```

and similarly for `exec_0002` and `exec_0003`.

In the standalone Ray run:

```text
<EXECUTION_DIR>/job_<SLURM_JOB_ID>_deisa-ray/callback_gantt.png
<EXECUTION_DIR>/job_<SLURM_JOB_ID>_deisa-ray/task_gantt.png
```

The IOPS launcher runs both scripts automatically at the end of each execution and writes their errors to:

```text
<job_dir>/gantt.log
```

If the files are missing, check `gantt.log` first.

### 9.4 Raw Ray task timing: `ray_tasks/<host>-<pid>.csv`

The `TaskTimerCallback` in `processing/diagnostics.py` records every Dask task executed by each Ray worker:

```csv
key,start,end,duration
"'MeshVx_0-finalize-...',1796652920.580478,1796652920.581587,0.001109"
"('fdistribu_0-write-...', 0, 0, 0, 5, 0)",1796652920.630276,1796652922.283537,1.653262
```

Columns:

| Column | Meaning |
|---|---|
| `key` | Dask task key, as a Python repr |
| `start` | task start time, seconds since the Unix epoch |
| `end` | task end time, seconds since the Unix epoch |
| `duration` | `end - start`, seconds |

Each Ray worker process writes its own file. The file name encodes the host and PID:

```text
<hostname>-<pid>.csv
```

This is useful if you want to build your own Gantt without the Ray timeline. The built-in `plot_task_gantt.py`, however, uses `ray-timeline.json`, not these CSVs.

### 9.5 Dask performance report

`dask-report.html` is produced by:

```python
with performance_report(filename="dask-report.html"):
    ...
```

It contains:

- the task stream;
- worker profiles;
- bandwidth;
- task durations.

Open it in any browser. It is self-contained.

### 9.6 Ray timeline

`ray-timeline.json` is produced at the end of `diagnostics.py`:

```python
if DEISA_VERSION == "ray":
    ray.timeline(filename=RAY_TIMELINE)
```

Open it at:

```text
https://ui.perfetto.dev
```

The file can be large. In one example run it was about 51 MB. It contains all Ray task events, including Dask tasks executed through `ray_dask_get` or `deisa_ray_get`.

### 9.7 Ray dashboard

During the run, if `ray[default]` is installed, the dashboard is available on the head node:

```text
http://<head-ip>:8265
```

From a login node, use an SSH tunnel:

```bash
ssh -L 8265:<head-node>:8265 <user>@<cluster-login>
```

then open `http://localhost:8265`.

The new `asynch-callbacks` branch does not require the dashboard for head discovery, but the dashboard is still useful for live inspection.

---

## 10. IOPS Reports and CSV

### 10.1 What `iops run` produces

`iops run` creates a run directory and writes:

- the per-execution metadata;
- the result CSV declared by `output.sink`;
- optionally the HTML report if `reporting.enabled: true`.

For `benchmark/insitu_iops.yaml`:

```yaml
output:
  sink:
    type: csv
    path: "{{ workdir }}/results_gys_compress.csv"
```

Observed result:

```text
benchmark/run_001/results_gys_compress.csv
```

For `benchmark/iops_isav.yaml`:

```text
benchmark/run_001/results_gys_deisa_bench.csv
```

The CSV is a flat table with one row per execution repetition. Its columns are grouped:

| Prefix | Content |
|---|---|
| `vars.*` | Swept and computed variables, e.g. `vars.deisa_mode`, `vars.mpi_ranks`, `vars.nbiter` |
| `metadata.*` | Slurm job id, status, submission time, return code, Slurm state |
| `metrics.*` | Metrics parsed from the simulation/analytics logs |

For `insitu_iops.yaml`, the parsed metrics are:

| Metric | Meaning |
|---|---|
| `metrics.time_pycall` | Time spent in the PDI pycall layer |
| `metrics.time_simulation_init` | Simulation initialisation |
| `metrics.time_bridge_init` | DEISA bridge initialisation |
| `metrics.time_full_simulation` | Main simulation loop |
| `metrics.time_analytics` | Total analytics time, including the idle wait for first data |
| `metrics.time_to_first_data` | Idle wait before the first analytics data |
| `metrics.time_analytics_after_first_data` | Analytics time after first data |
| `metrics.time_hyperblock` | Hyperblock callback time |
| `metrics.time_checkpoint` | Checkpoint callback time |
| `metrics.time_diagnostics` | Fluid moments callback time |
| `metrics.time_pca` | PCA callback time |
| `metrics.time_total` | Total simulation time reported by the C++ code |

`time_moments_derivative` is printed in `analytics.log` but is not aggregated by the default parser. Add it to `parser.metrics` and `parser_script` if you need it.

### 10.2 Generating the HTML report

Manual:

```bash
cd benchmark
iops report run_001
```

This reads the run directory and writes by default:

```text
benchmark/run_001/analysis_report.html
```

It works whether or not `reporting.enabled` was set during the run, as long as the run directory is complete.

Custom report configuration:

```bash
iops report run_001 --report-config run_001/report_config.yaml
```

Custom output path:

```bash
iops report run_001 --output /path/to/report.html
```

Export static images:

```bash
python -m pip install "iops-benchmark[plots]"
iops report run_001 --export-plots --plot-format png
```

The images are written to:

```text
benchmark/run_001/__iops_plots/
```

Supported formats: `pdf`, `png`, `svg`, `jpg`, `webp`.

The HTML report contains, by default:

- test summary;
- best results;
- variable impact analysis;
- parallel coordinates;
- custom plots;
- resource sampling summary, if probes are configured;
- image gallery, if configured.

### 10.3 Automatic report generation

To generate the report right after `iops run`, add to the main YAML:

```yaml
reporting:
  enabled: true
```

The current `benchmark/insitu_iops.yaml` does not contain a `reporting` section, so the manual `iops report` command is the normal path.

The run directory contains an auto-generated template:

```text
benchmark/run_001/report_config.yaml
```

It lists the available variables and metrics. You can edit it and reuse it without rerunning the benchmark:

```bash
iops report run_001 --report-config run_001/report_config.yaml
```

### 10.4 Custom plots for the three backends

Example `report_config.yaml` fragment:

```yaml
reporting:
  enabled: true
  output_filename: analysis_report.html

  theme:
    style: plotly_white

  metrics:
    time_full_simulation:
      plots:
        - type: bar
          x_var: deisa_mode
          group_by: mpi_ranks
          title: "Full simulation time by backend"
          yaxis_label: "seconds"

    time_analytics:
      plots:
        - type: bar
          x_var: deisa_mode
          group_by: mpi_ranks
          title: "Analytics time by backend"
          yaxis_label: "seconds"

    time_checkpoint:
      plots:
        - type: bar
          x_var: deisa_mode
          group_by: mpi_ranks
          title: "Checkpoint callback time by backend"
          yaxis_label: "seconds"

    time_pca:
      plots:
        - type: bar
          x_var: deisa_mode
          group_by: mpi_ranks
          title: "PCA callback time by backend"
          yaxis_label: "seconds"
```

Then:

```bash
iops report run_001 --report-config report_config.yaml
```

`deisa_mode` is a string variable with values `dask`, `ray-0`, `ray-1`, so it is a natural categorical x-axis for backend comparisons.

### 10.5 Plotting the CSV yourself

The CSV is the raw, flat data source. Example with pandas and matplotlib:

```python
import pandas as pd
import matplotlib.pyplot as plt

df = pd.read_csv("benchmark/run_001/results_gys_compress.csv")

summary = (
    df.groupby("vars.deisa_mode")[
        [
            "metrics.time_full_simulation",
            "metrics.time_analytics",
            "metrics.time_checkpoint",
            "metrics.time_pca",
        ]
    ]
    .agg(["mean", "std"])
)

print(summary)

summary.xs("mean", axis=1, level=1).plot.bar(
    ylabel="seconds",
    title="GYSELA in-situ analytics: Dask vs Ray vs Ray+partitioning",
)
plt.tight_layout()
plt.savefig("backend_comparison.png", dpi=150)
```

Because the columns are prefixed, you can also select exactly what you need:

```python
df["backend"] = df["vars.deisa_mode"]
df["full_sim"] = df["metrics.time_full_simulation"]
df["analytics"] = df["metrics.time_analytics"]
```

Inspect the executions:

```bash
iops find run_001 --show-command
iops find run_001 deisa_mode=ray-1
iops find run_001 --status FAILED
```

### 10.6 Putting the Gantt charts in the report

The Gantt PNGs are generated outside IOPS. If you want them in the HTML report, use the IOPS gallery:

```yaml
reporting:
  enabled: true
  gallery:
    enabled: true
    sources:
      - "{{ execution_dir }}/job_*/callback_gantt.png"
      - "{{ execution_dir }}/job_*/task_gantt.png"
```

Alternatively, copy them into an `images/` folder next to the execution and enable the convention folder:

```yaml
reporting:
  enabled: true
  gallery:
    enabled: true
    folder: images
    pattern: "*.png"
```

---

## 11. Troubleshooting

### `ModuleNotFoundError: No module named 'deisa.ray'`

The wrong deisa package is visible.

```bash
python -c "import deisa.ray; print(deisa.ray.__file__)"
```

If the path is under the Spack view:

- remove `py-deisa-ray` from `toolchains/adastra/mi250/environment.sh`;
- reinstall:

```bash
python -m pip uninstall -y deisa-ray
python -m pip install --force-reinstall \
  "git+https://github.com/deisa-project/deisa-ray.git@asynch-callbacks"
```

### `deisa-ray version is still 0.1.7`

The pip install did not replace the old package, or the Spack view shadows it.

```bash
python -m pip show deisa-ray
python -m pip show -f deisa-ray | head
```

Check that the location is under `.gys_env` / `.gys` and not under the Spack view.

### `Please use HIP_VISIBLE_DEVICES instead of ROCR_VISIBLE_DEVICES`

Ray raises this when Slurm sets `ROCR_VISIBLE_DEVICES` but `HIP_VISIBLE_DEVICES` is unset. The analytics side is CPU-only. The launch scripts already do:

```bash
unset ROCR_VISIBLE_DEVICES
export HIP_VISIBLE_DEVICES=""
```

Keep that in any custom launcher.

### Ray head not reachable

Check:

```bash
cat <job_dir>/ray-head.log
cat <job_dir>/ray-worker.log
```

The head must listen on the high-speed interface (`hsn0`) and the workers must use the same address. If `auto` discovery fails, set:

```bash
export RAY_ADDRESS=<head-ip>:6379
```

or:

```bash
export DEISA_RAY_ADDRESS=<head-ip>:6379
```

### Dashboard port 8265 not reachable

The new branch does not need it, but if you want it:

```bash
python -m pip install "ray[default]>=2.48"
```

and check `ray-head.log`.

### `No module named distributed` in Dask mode

The Dask backend needs `distributed`:

```bash
python -m pip install "distributed==2025.5.0"
```

In Ray mode, do not use a `distributed.Client`.

### No Gantt file

Check:

```bash
cat <job_dir>/gantt.log
```

Common causes:

- `sim.log` has fewer than two `[gantt] timestep=` lines;
- `analytics.log` has no `[gantt]` callback lines;
- for `task_gantt.png`:
  - Dask mode: `dask-report.html` is missing;
  - Ray mode: `ray-timeline.json` is missing.

Regenerate manually:

```bash
python processing/utils/plot_gantt.py <job_dir> -o callback_gantt.png
python processing/utils/plot_task_gantt.py <job_dir> -o task_gantt.png
```

### Analytics finish after the simulation

In Ray mode, the simulation waits for `analytics_done` at the end, up to 300 seconds. If the analytics are slower:

- increase `ANALYTICS_TIMEOUT` in `pdi_out_diags.yaml`;
- reduce the diagnostic frequency (`Output.nbiter_diag`);
- reduce the checkpoint frequency;
- check `time_checkpoint`, `time_hyperblock`, `time_pca` in `analytics.log`;
- inspect the task Gantt for serialisation or cross-node transfers.

### IOPS report missing

`iops report` is not automatically run unless `reporting.enabled: true`. Run:

```bash
cd benchmark
iops report run_001
```

### `iops` not found

```bash
python -m pip install "iops-benchmark[bayesian]"
```

### `BASE_DIR` is wrong in IOPS

The `insitu_iops.yaml` script uses:

```jinja
BASE_DIR=${BASE_DIR:-$(cd "{{ execution_dir }}/../../../../.." && pwd)}
```

This expects `execution_dir` to be:

```text
<repo>/benchmark/run_001/runs/exec_000X/repetition_001
```

so run IOPS from:

```bash
cd benchmark
```

If you run it from another directory, set `BASE_DIR` explicitly in the environment or edit the expression.

---

## 12. Quick Command Cheat Sheet

### Build

```bash
source toolchains/adastra/mi250/environment.sh
python -m venv .gys_env
source .gys_env/bin/activate
python -m pip install -e ".[dev]"

cmake -S . -B build \
  -DCMAKE_TOOLCHAIN_FILE=toolchains/adastra/mi250/toolchain.cmake
cmake --build build -j 8
```

### Install the asynch-callbacks deisa-ray

```bash
# remove `py-deisa-ray \` from toolchains/adastra/mi250/environment.sh
source toolchains/adastra/mi250/environment.sh
source .gys_env/bin/activate        # or .gys/bin/activate

python -m pip install --force-reinstall \
  "git+https://github.com/deisa-project/deisa-ray.git@asynch-callbacks"
```

### Run without analytics

```bash
srun -n 4 build/simulations/deisa_bench/gys_deisa_bench \
  simulations/deisa_bench/params/params_landau_damping.yaml \
  simulations/deisa_bench/params/pdi_out.yaml
```

### Run Deisa-Dask

```bash
cd simulations/deisa_bench
./deisa-dask_launch_script.sh 1 1 \
  params/params_landau_damping.yaml \
  params/pdi_out_diags.yaml
```

### Run Deisa-Ray

```bash
cd simulations/deisa_bench
RAY_CPUS=48 RAY_WORKER_CPUS=56 EXECUTION_DIR=$PWD \
  sbatch deisa-ray_launch_script.sh
```

For plain Ray, set `DEISA_DISTRIBUTED_SCHEDULING=0` in the script. For Ray + partitioning, leave `1`.

### Run the three modes with IOPS

```bash
cd benchmark
iops run insitu_iops.yaml --machine adastra-mi250 --dry-run
iops run insitu_iops.yaml --machine adastra-mi250
```

### Find and report

```bash
cd benchmark
iops find run_001 --show-command
iops find run_001 deisa_mode=ray-1
iops report run_001
iops report run_001 --report-config run_001/report_config.yaml
iops report run_001 --export-plots --plot-format png
```

### Gantt charts

```bash
python processing/utils/plot_gantt.py <job_dir> -o callback_gantt.png
python processing/utils/plot_task_gantt.py <job_dir> -o task_gantt.png
```

### Outputs to look at

```text
<job_dir>/callback_gantt.png
<job_dir>/task_gantt.png
<job_dir>/dask-report.html                 # Dask only
<job_dir>/ray-timeline.json                # Ray only
<job_dir>/ray_tasks/<host>-<pid>.csv       # Ray only
<job_dir>/analytics.log
<job_dir>/sim.log
<run_dir>/results_gys_compress.csv
<run_dir>/analysis_report.html
<run_dir>/__iops_plots/                    # with --export-plots
```

---

That is the full workflow: replace the Spack `py-deisa-ray` with the `asynch-callbacks` branch, launch the simulation through either the standalone launchers or `benchmark/insitu_iops.yaml`, and use the job-folder Gantt charts plus the IOPS HTML report and CSV for analysis.
