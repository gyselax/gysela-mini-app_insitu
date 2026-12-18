# Gysela Mini Apps

A minimal application demonstrating GYSELA I/O operations and testing the CPU performance scaling for 5D particle distribution functions.

This repository contains mini apps that allow easy coupling with GyselaX++.

## Installing

```bash
git clone git@github.com:gyselax/gysela-mini-app_io.git
cd gysela-mini-app_io
git submodule update --init --recursive
```

## Software environment

The dependencies come from the `mini-app-insitu` project of [spack-stack](https://github.com/gyselax/spack-stack), included as the `spack-stack` submodule and pinned to a release tag.

The platforms are the directories `spack-stack/platforms/<site>/<arch>/`, for example:

- `adastra/genoa` — Adastra (Genoa CPU)
- `adastra/mi250` — Adastra (MI250)
- `persee/xeon` — Persee (CPU); default of `installer.sh` on Persee hosts
- `persee/v100` — Persee (V100)

The environment is shared by the users of a platform. If it is not installed yet for the pinned version, build it once (this takes hours, see `spack-stack/README.md`):

```bash
./spack-stack/install.sh --platform <site> --arch <arch> --project mini-app-insitu
```

Then activate it in every new shell or job script:

```bash
. ./spack-stack/activate.sh --platform <site> --arch <arch> --project mini-app-insitu
```

## Quick install

After cloning and initializing submodules, activate the environment, create the Python venv, build and run the tests with:

```bash
./installer.sh <site>/<arch>
```

Example on Adastra (MI250): `./installer.sh adastra/mi250`

## Manual installation

```bash
. ./spack-stack/activate.sh --platform <site> --arch <arch> --project mini-app-insitu
python -m venv .gys_env    # skip if .gys_env already exists
source .gys_env/bin/activate
pip install -e ".[dev]"
```

## Building

By default, the deisa_bench app is built, with the toolchain file of the platform:

```bash
cmake -S . -B build -DCMAKE_TOOLCHAIN_FILE=spack-stack/platforms/<site>/<arch>/toolchain.cmake
cmake --build build -j 4
```

## Updating the software environment

To move to another spack-stack release:

```bash
git -C spack-stack fetch --tags
git -C spack-stack checkout <tag>
git add spack-stack
```

Each release builds environments named after its version (`mini-app-insitu-<arch>-<version>`), so install the new one before using it.

## Python venv

In order to use the python tools, you'll need to execute the following commands from the repo's root:
```bash
source .gys_env/bin/activate
```

The in-situ analytics in `processing/` are run next to the simulation through deisa; see the app README.

## Running

Each app has its own usage instructions. See the README file in the corresponding `simulations/` folder for details.

The mini-app (`simulations/deisa_bench/`, executable `gys_deisa_bench`) takes a GYSELA YAML config and a PDI config on the command line: `params/pdi_out.yaml` without analytics, `params/pdi_out_diags.yaml` with the deisa in-situ analytics. Case-specific templates are `params/params_landau_damping.yaml` and `params/params_two_stream.yaml`.

