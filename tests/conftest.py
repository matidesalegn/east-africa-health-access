import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    """Local Spark with Sedona (jars must be on the classpath: the Docker image has them)."""
    os.environ.setdefault("SCARF_NO_ANALYTICS", "true")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from sedona.spark import SedonaContext

    s = (SedonaContext.builder().master("local[2]").appName("tests")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false")
         .config("spark.eventLog.enabled", "false")  # the image logs to /data, absent in tests
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
    s = SedonaContext.create(s)
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
