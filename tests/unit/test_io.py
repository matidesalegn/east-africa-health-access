"""Overwrite semantics of the lake writer, without Spark: a recorder stands in for the DataFrame."""
from pathlib import Path

import pytest

from health_access import io

ROOT = Path(__file__).resolve().parents[2]


class Recorder:
    """Looks like df.write: remembers the options and the partition columns."""

    def __init__(self):
        self.options, self.partitions = {}, ()
        self.write = self

    def mode(self, _):
        return self

    format = save = mode

    def option(self, key, value):
        self.options[key] = value
        return self

    def partitionBy(self, *cols):  # noqa: N802 (Spark's name)
        self.partitions = cols
        return self


@pytest.fixture
def df(monkeypatch):
    monkeypatch.setattr(io, "has_geometry", lambda _: False)
    return Recorder()


def test_one_country_is_replaced_alone_by_default(df):
    io.write_table(df, "/lake/silver/population_h3", partition_by=["country"])
    assert df.partitions == ("country",) and "partitionOverwriteMode" not in df.options


def test_replace_all_drops_the_partitions_that_are_not_in_the_new_data(df):
    io.write_table(df, "/lake/silver/facilities", partition_by=["partition_country"], replace_all=True)
    assert df.options["partitionOverwriteMode"] == "static"


def test_facilities_are_rebuilt_whole():
    """Gold reads this table without a country filter, so old partitions would count as facilities."""
    code = (ROOT / "src/health_access/jobs/silver.py").read_text()
    call = code.split('cfg.table("silver", "facilities"),')[1].split(")\n")[0]
    assert "replace_all=True" in call
