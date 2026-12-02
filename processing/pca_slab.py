"""Part of fdistribu sent for the PCA: about PCA_VX_FRACTION of the vx points, around the middle
of the domain, with all the other dimensions complete.

Like the hyperblock, the vx extent is aligned to the MPI decomposition so that every rank
holding a part of it holds a piece of the same shape: when the local vx chunks are larger than
the target, the extent lies inside one chunk; otherwise it is rounded to whole local chunks.
"""

from processing.hyperblock import _extent

PCA_VX_FRACTION = 0.25
VX_AXIS = 3


def pca_piece(global_shape, local_shape, local_starts, fraction=PCA_VX_FRACTION):
    """This rank's piece of the PCA slab: its deisa layout and its selection in the local
    fdistribu, or (None, None) when the rank holds no part of the slab."""
    n_global, n_local, local_start = global_shape[VX_AXIS], local_shape[VX_AXIS], local_starts[VX_AXIS]
    start, size, piece = _extent(n_global, n_local, fraction)
    low, high = max(start, local_start), min(start + size, local_start + n_local)
    if low >= high:
        return None, None
    position = [s // n for s, n in zip(local_starts, local_shape)]
    position[VX_AXIS] = (low - start) // piece
    layout = {
        "global_shape": tuple(size if axis == VX_AXIS else n for axis, n in enumerate(global_shape)),
        "chunk_shape": tuple(piece if axis == VX_AXIS else n for axis, n in enumerate(local_shape)),
        "chunk_position": tuple(position),
    }
    selection = (slice(None),) * VX_AXIS + (slice(low - local_start, high - local_start),)
    return layout, selection
