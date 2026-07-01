from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Generic, Iterable, TypeVar

E = TypeVar("E")
K = TypeVar("K")


class WarehouseRepository(ABC, Generic[E, K]):
    # generic repository contract; writes are append-only (temporal)

    @abstractmethod
    def save(self, entity: E) -> E: ...

    @abstractmethod
    def delete(self, entity: E) -> None: ...

    @abstractmethod
    def delete_all(self, partition_key: K) -> None: ...

    @abstractmethod
    def find_latest(self, partition_key: K) -> E | None: ...

    @abstractmethod
    def find_all(self, partition_key: K) -> Iterable[E]: ...
