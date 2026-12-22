"""Shared, unit-tested logic for the GHCN-Daily Africa lakehouse on Databricks.

Pipeline files and job scripts stay thin and import from here, so the rules that decide
what lands, what is quarantined and what the model sees are tested on a laptop.
"""

__version__ = "0.1.0"
