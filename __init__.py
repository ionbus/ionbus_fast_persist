"""ionbus_fast_persist - High-performance Python persistence layers.

This package provides two persistence solutions:
- WALDuckDBStorage: Date-based storage isolation
- CollectionFastPersist: Collection-based organization
"""

from __future__ import annotations

from ionbus_fast_persist.collection_fast_persist import (
    CollectionConfig,
    CollectionFastPersist,
)
from ionbus_fast_persist.dated_fast_persist import (
    WALConfig,
    WALDuckDBStorage,
)
from ionbus_fast_persist.fast_persist_common import (
    ExtraSchemaError,
    StorageKeys,
    parse_timestamp,
)

from ._package_version import __version__ as __version__

__all__ = [
    "CollectionConfig",
    "CollectionFastPersist",
    "ExtraSchemaError",
    "StorageKeys",
    "WALConfig",
    "WALDuckDBStorage",
    "parse_timestamp",
]
