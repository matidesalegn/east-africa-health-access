"""Typed pipeline configuration loaded from config/pipeline.yaml (env vars override paths)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_CONFIG = Path(os.environ.get("PIPELINE_CONFIG", "config/pipeline.yaml"))


@dataclass(frozen=True)
class FacilityConfig:
    place_categories: dict[str, list[str]]
    land_use_classes: dict[str, list[str]]
    min_place_confidence: float = 0.5
    dedup_radius_m: float = 150.0
    extra_facility_csv: str | None = None

    def place_level(self) -> dict[str, str]:
        return {c: level for level, cats in self.place_categories.items() for c in cats}

    def land_use_level(self) -> dict[str, str]:
        return {c: level for level, cats in self.land_use_classes.items() for c in cats}


@dataclass(frozen=True)
class Config:
    countries: list[str]
    sample_countries: list[str]
    overture_release: str
    hrsl_vrt: str
    hrsl_bucket_url: str
    landing: str
    lake: str
    h3_resolution: int
    hotspot_resolution: int
    chunk_blocks: int
    facilities: FacilityConfig
    distance_bands_km: list[float]
    headline_km: float
    underserved_km: float
    top_hotspots_per_country: int
    knn_candidates: int = 5
    shuffle_partitions: int = 64
    raw: dict = field(default_factory=dict, repr=False)

    # Lake layout: one folder per table, GeoParquet or Parquet inside.
    def table(self, layer: str, name: str) -> str:
        return f"{self.lake}/{layer}/{name}"

    @property
    def overture_landing(self) -> str:
        return f"{self.landing}/overture/release={self.overture_release}"

    @property
    def hrsl_landing(self) -> str:
        return f"{self.landing}/hrsl"

    def with_countries(self, countries: list[str]) -> Config:
        return _replace(self, countries=countries)


def _replace(cfg: Config, **changes) -> Config:
    from dataclasses import replace

    return replace(cfg, **changes)


def validate(cfg: Config) -> None:
    errors = []
    if not cfg.countries:
        errors.append("study_area.countries is empty")
    if any(len(c) != 2 or not c.isupper() for c in cfg.countries):
        errors.append("countries must be ISO 3166-1 alpha-2 codes, upper case")
    if not 0 <= cfg.h3_resolution <= 15 or not 0 <= cfg.hotspot_resolution < cfg.h3_resolution:
        errors.append("h3: need 0 <= hotspot_resolution < resolution <= 15")
    if sorted(cfg.distance_bands_km) != cfg.distance_bands_km or cfg.distance_bands_km[0] <= 0:
        errors.append("access.distance_bands_km must be positive and ascending")
    if cfg.headline_km not in cfg.distance_bands_km:
        errors.append("access.headline_km must be one of distance_bands_km")
    if cfg.knn_candidates < 1:
        errors.append("access.knn_candidates must be at least 1")
    if not 0 <= cfg.facilities.min_place_confidence <= 1:
        errors.append("facilities.min_place_confidence must be in [0, 1]")
    levels = set(cfg.facilities.place_categories) | set(cfg.facilities.land_use_classes)
    if not levels <= {"hospital", "primary_care"}:
        errors.append(f"unknown facility levels: {sorted(levels - {'hospital', 'primary_care'})}")
    if errors:
        raise ValueError("invalid pipeline config: " + "; ".join(errors))


def load(path: Path | str = DEFAULT_CONFIG) -> Config:
    raw = yaml.safe_load(Path(path).read_text())
    sa, src, fac, acc = raw["study_area"], raw["sources"], raw["facilities"], raw["access"]
    cfg = Config(
        countries=list(sa["countries"]),
        sample_countries=list(sa.get("sample_countries", sa["countries"])),
        overture_release=str(src["overture_release"]),
        hrsl_vrt=src["hrsl_vrt"],
        hrsl_bucket_url=src["hrsl_bucket_url"].rstrip("/"),
        landing=os.environ.get("LANDING_DIR", raw["paths"]["landing"]),
        lake=os.environ.get("LAKE_DIR", raw["paths"]["lake"]),
        h3_resolution=int(raw["h3"]["resolution"]),
        hotspot_resolution=int(raw["h3"]["hotspot_resolution"]),
        chunk_blocks=int(raw["raster"]["chunk_blocks"]),
        facilities=FacilityConfig(
            place_categories=fac["place_categories"],
            land_use_classes=fac["land_use_classes"],
            min_place_confidence=float(fac["min_place_confidence"]),
            dedup_radius_m=float(fac["dedup_radius_m"]),
            extra_facility_csv=fac.get("extra_facility_csv"),
        ),
        distance_bands_km=[float(b) for b in acc["distance_bands_km"]],
        headline_km=float(acc["headline_km"]),
        underserved_km=float(acc["underserved_km"]),
        top_hotspots_per_country=int(acc["top_hotspots_per_country"]),
        knn_candidates=int(acc.get("knn_candidates", 5)),
        shuffle_partitions=int(raw.get("spark", {}).get("shuffle_partitions", 64)),
        raw=raw,
    )
    validate(cfg)
    return cfg
