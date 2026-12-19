"""Optional Dagster orchestration over the existing pipeline (``uv sync --group orchestration``).

The ``oddsbook`` CLI remains the supported path; :mod:`oddsbook.orchestration.definitions` only
wraps the same ``run_*`` entry points as Dagster assets.
"""
