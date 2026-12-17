"""Runtime configuration. Paths work for a local folder or an ADLS Gen2 abfss:// URI."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class LakeConfig:
    landing: str = "data/landing"   # e.g. abfss://landing@<account>.dfs.core.windows.net
    lake: str = "data/lake"         # e.g. abfss://lakehouse@<account>.dfs.core.windows.net
    table_format: str = "parquet"   # "delta" on Databricks / Synapse / Fabric

    def path(self, layer: str, table: str) -> str:
        return f"{self.lake.rstrip('/')}/{layer}/{table}"

    @staticmethod
    def hash_salt() -> str:
        """Salt for pseudonymizing member identifiers.

        Read from the environment (in Azure: a Key Vault-backed secret scope / app setting).
        Never commit a real salt. The fallback exists only so local demos and tests run.
        """
        return os.environ.get("LAKEHOUSE_HASH_SALT", "local-dev-only-salt")
