"""Schema v4: worker container environment telemetry (CONTRACTS §4.3, §5).

``workers.environment`` holds the last report's isolation details as JSON:
``local_volumes``, ``cache_path``, ``home_mounts`` and ``overlay``. Keys are
absent when the daemon did not report them (older daemons).
"""

VERSION = 4

SQL = """
ALTER TABLE workers ADD COLUMN environment TEXT NOT NULL DEFAULT '{}';
"""
