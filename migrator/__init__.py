"""CRM migration engine.

Moves data between CRM providers through a provider-neutral canonical
model, with durable SQLite state, idempotent re-runs, crash resume,
reference-cycle handling, and a reconciliation layer.
"""

__version__ = "1.0.0"
