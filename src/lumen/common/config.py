"""Environment configuration. Loads conf/env.yml (or env.example.yml) and job widget overrides."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

_CONF_DIR = Path(__file__).resolve().parents[3] / "conf"


@dataclass(frozen=True)
class LumenConfig:
    catalog: str
    schemas: dict = field(default_factory=dict)
    landing_volume: str = "raw"
    seed: int = 20261224
    scale: float = 1.0
    kafka: dict = field(default_factory=dict)
    warehouse_id: str = ""

    def fq(self, layer: str, table: str) -> str:
        """Fully qualified table name, for example fq('silver', 'dim_client')."""
        return f"{self.catalog}.{self.schemas.get(layer, layer)}.{table}"

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schemas.get('landing', 'landing')}/{self.landing_volume}"


def load_config(overrides: dict | None = None) -> LumenConfig:
    path = _CONF_DIR / "env.yml"
    if not path.exists():
        path = _CONF_DIR / "env.example.yml"
    data = yaml.safe_load(path.read_text())
    data.update({k: v for k, v in (overrides or {}).items() if v not in (None, "")})
    if "LUMEN_CATALOG" in os.environ:
        data["catalog"] = os.environ["LUMEN_CATALOG"]
    data["scale"] = float(data.get("scale", 1))
    data["seed"] = int(data.get("seed", 20261224))
    return LumenConfig(**{k: data[k] for k in LumenConfig.__dataclass_fields__ if k in data})


def load_models_config() -> dict:
    data = yaml.safe_load((_CONF_DIR / "models.yml").read_text())
    # Explicit role overrides support endpoint names that differ across workspaces.
    haiku = os.getenv("LUMEN_HAIKU_ENDPOINT")
    sonnet = os.getenv("LUMEN_SONNET_ENDPOINT")
    for role, settings in data.get("roles", {}).items():
        override = haiku if role in {"router", "extractor", "summariser"} else sonnet
        settings["endpoint"] = os.getenv(f"LUMEN_{role.upper()}_ENDPOINT") or override or settings["endpoint"]
    if os.getenv("LUMEN_EMBED_ENDPOINT"):
        data["embeddings"]["endpoint"] = os.environ["LUMEN_EMBED_ENDPOINT"]
    router = data["roles"]["router"]["endpoint"]
    writer = data["roles"]["writer"]["endpoint"]
    data["fallbacks"] = {router: writer, writer: router}
    return data


def load_dq_rules() -> list[dict]:
    return yaml.safe_load((_CONF_DIR / "dq_rules.yml").read_text())["rules"]
