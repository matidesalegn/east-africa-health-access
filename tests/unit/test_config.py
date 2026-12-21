from dataclasses import replace
from pathlib import Path

import pytest

from health_access import config

ROOT = Path(__file__).resolve().parents[2]


def test_default_config_loads_and_validates():
    cfg = config.load(ROOT / "config" / "pipeline.yaml")
    assert "ET" in cfg.countries and cfg.sample_countries
    assert cfg.headline_km in cfg.distance_bands_km
    assert cfg.facilities.place_level()["hospital"] == "hospital"
    assert cfg.table("gold", "cell_access").endswith("/gold/cell_access")


def test_env_overrides_paths(monkeypatch):
    monkeypatch.setenv("LAKE_DIR", "/srv/lake-x")
    assert config.load(ROOT / "config" / "pipeline.yaml").lake == "/srv/lake-x"


@pytest.mark.parametrize("change, message", [
    ({"countries": ["eth"]}, "alpha-2"),
    ({"distance_bands_km": [5.0, 2.0]}, "ascending"),
    ({"headline_km": 3.0}, "headline_km"),
    ({"hotspot_resolution": 9}, "hotspot_resolution"),
])
def test_validation_rejects_bad_values(change, message):
    cfg = replace(config.load(ROOT / "config" / "pipeline.yaml"), **change)
    with pytest.raises(ValueError, match=message):
        config.validate(cfg)
