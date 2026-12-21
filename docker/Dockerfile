# One image for every role: Spark master, Spark workers, the job (driver) container and
# the extract step. Python 3.12 + Java 17 + Spark 4.1 + Apache Sedona 1.9 + rasterio/GDAL.
# Workers need the same Python packages as the driver, because executors run the raster
# reads (rasterio) and Python UDFs; one image guarantees that.
ARG BASE_IMAGE=python:3.12-slim-bookworm
ARG JRE_IMAGE=eclipse-temurin:17-jre-noble

FROM ${JRE_IMAGE} AS jre

FROM ${BASE_IMAGE}
ARG SPARK_VERSION=4.1.1
ARG SEDONA_VERSION=1.9.1
ARG GEOTOOLS_WRAPPER=1.9.1-33.5

COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/venv/bin:/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SCARF_NO_ANALYTICS=true \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    SPARK_HOME=/opt/venv/lib/python3.12/site-packages/pyspark \
    SPARK_WORKER_DIR=/tmp/spark-worker

# Behind a TLS-inspecting proxy, pass its CA without baking it into the image:
#   docker build --secret id=extra_ca,src=/path/to/ca.pem ...
# rasterio's wheel bundles GDAL but links the system expat library (present in the full
# python image, installed here for slim).
RUN --mount=type=secret,id=extra_ca,required=false \
    if ldconfig -p | grep -q libexpat.so.1; then exit 0; fi \
    && if [ -f /run/secrets/extra_ca ]; then \
      echo 'Acquire::https::CAInfo "/run/secrets/extra_ca";' > /etc/apt/apt.conf.d/99extra-ca \
      && sed -i 's|http://|https://|g' /etc/apt/sources.list.d/debian.sources; fi \
    && apt-get update && apt-get install -y --no-install-recommends libexpat1 \
    && rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/99extra-ca
COPY requirements.lock /tmp/requirements.lock
COPY docker/fetch_jars.py /tmp/fetch_jars.py
RUN --mount=type=secret,id=extra_ca,required=false \
    if [ -f /run/secrets/extra_ca ]; then \
      export SSL_CERT_FILE=/run/secrets/extra_ca PIP_CERT=/run/secrets/extra_ca; fi \
    && python -m venv /opt/venv \
    && pip install --no-cache-dir "pyspark==${SPARK_VERSION}" "apache-sedona==${SEDONA_VERSION}" "setuptools>=69" \
       -r /tmp/requirements.lock \
    # Sedona's Spark jar and its GeoTools wrapper from Maven Central, checksum-verified.
    && python /tmp/fetch_jars.py \
      "org.apache.sedona:sedona-spark-shaded-4.1_2.13:${SEDONA_VERSION}" \
      "org.datasyslab:geotools-wrapper:${GEOTOOLS_WRAPPER}"

COPY docker/spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf
COPY docker/entrypoint.sh /usr/local/bin/entrypoint

RUN useradd --create-home --uid 1000 app && mkdir -p /data && chown app /data
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir --no-deps --no-build-isolation -e .
COPY config ./config
COPY tests ./tests
RUN chown -R app /app
USER app
ENTRYPOINT ["entrypoint"]
CMD ["job"]
