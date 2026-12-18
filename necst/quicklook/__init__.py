"""Spectral quicklook for NECST/XFFTS observations.

The package is split into a read-only producer side and a viewer side.

* ``necstdb_tail``: incremental, complete-record-only reader of NECSTDB tables.
* ``catalog`` / ``config``: product catalog and ``[quicklook]`` setting resolution.
* ``accumulator``: TP time series, spectrum units, rough calibration, running mean.
* ``contract``: on-disk data contract (atomic JSON / NPZ writes, directory layout).
* ``producer``: sidecar process that follows a record directory.
* ``mirror``: rsync pull of the producer output and sync status bookkeeping.
* ``viewer``: small HTTP service and web UI reading the data contract.

The modules depend only on the Python standard library and NumPy, so that the
viewer and mirror can run on an analysis PC without ROS. Design documents are
in ``docs/quicklook``.
"""

CONTRACT_SCHEMA_VERSION = "necst_quicklook_contract_v2"
