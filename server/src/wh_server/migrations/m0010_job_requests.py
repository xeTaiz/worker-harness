"""Schema v10: exact GPUs and declared minimums of a job (CONTRACTS §4.4).

``target_gpu_uuids`` is a JSON list of device UUIDs in the requested order, or NULL for any GPUs.
The minimums are information for other users. NULL means not declared.
"""

VERSION = 10

SQL = """
ALTER TABLE jobs ADD COLUMN target_gpu_uuids TEXT;
ALTER TABLE jobs ADD COLUMN min_vram_gb REAL;
ALTER TABLE jobs ADD COLUMN min_ram_gb REAL;
ALTER TABLE jobs ADD COLUMN min_cpus REAL;
"""
