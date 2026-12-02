"""One netCDF (HDF5) file per chunk of dask arrays, written by the task that holds the chunk."""

from pathlib import Path

import dask.array as da
import numpy as np
import xarray as xr


def chunk_writes(variables, dims, coords, out_dir, prefix, attrs):
    """Dask array with one element per chunk, whose computation writes each chunk to its own file.

    variables maps names to dask arrays of the same shape and chunks, with dimensions dims;
    coords maps some of the dims to the numpy coordinates of the whole arrays. The chunk at
    chunk location (i, j, ...) is written to <out_dir>/<prefix>_c<i>-<j>-....h5 with the
    coordinates of its part of the arrays, and with attrs plus its start indices in the arrays
    (global_start) and its chunk location (chunk_index). Each write runs as a task on the
    chunk, so where the chunk is held.
    """
    names = list(variables)
    arrays = list(variables.values())
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_dir = str(out_dir)

    def write(*blocks, block_info=None):
        location = block_info[0]["array-location"]
        index = block_info[0]["chunk-location"]
        chunk_coords = {dim: coords[dim][start:stop] for dim, (start, stop) in zip(dims, location) if dim in coords}
        dataset = xr.Dataset(
            {name: (dims, block) for name, block in zip(names, blocks)},
            coords=chunk_coords,
            attrs=dict(attrs, global_start=[start for start, _ in location], chunk_index=list(index)),
        )
        dataset.to_netcdf(f"{out_dir}/{prefix}_c{'-'.join(map(str, index))}.h5", engine="h5netcdf")
        return np.ones((1,) * len(dims), dtype=np.int8)

    return da.map_blocks(write, *arrays, dtype=np.int8, chunks=tuple((1,) * len(c) for c in arrays[0].chunks))
