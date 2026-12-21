"""Download pinned jars from Maven Central into the PySpark jars folder, verifying SHA-1."""
import hashlib
import os
import sys
import urllib.request

import pyspark

MAVEN = "https://repo1.maven.org/maven2"


def fetch(group: str, artifact: str, version: str, dest: str) -> None:
    base = f"{MAVEN}/{group.replace('.', '/')}/{artifact}/{version}/{artifact}-{version}.jar"
    data = urllib.request.urlopen(base, timeout=300).read()  # noqa: S310 (fixed https host)
    expected = urllib.request.urlopen(base + ".sha1", timeout=60).read().decode().split()[0]  # noqa: S310
    actual = hashlib.sha1(data).hexdigest()  # noqa: S324 (Maven publishes SHA-1 checksums)
    if actual != expected:
        sys.exit(f"checksum mismatch for {artifact}: {actual} != {expected}")
    with open(os.path.join(dest, f"{artifact}-{version}.jar"), "wb") as fh:
        fh.write(data)
    print(f"ok {artifact}-{version}.jar ({len(data) / 1e6:.1f} MB)")


if __name__ == "__main__":
    jars = os.path.join(os.path.dirname(pyspark.__file__), "jars")
    for coord in sys.argv[1:]:
        fetch(*coord.split(":"), jars)
