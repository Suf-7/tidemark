from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path

from .lake import TableSpec


@dataclass(frozen=True)
class Config:
    prefix: str
    tables: dict[str, TableSpec]


def load(path: str | Path) -> Config:
    data = tomllib.loads(Path(path).read_text())
    tables = {
        name: TableSpec(name, tuple(t["key"]), t["columns"])
        for name, t in data["tables"].items()
    }
    return Config(data["prefix"], tables)
