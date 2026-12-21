#!/usr/bin/env bash
# Roles: master | worker | job | <any command>
set -euo pipefail
role="${1:-job}"
case "$role" in
  master)
    exec spark-class org.apache.spark.deploy.master.Master \
      --host "$(hostname)" --port 7077 --webui-port 8080 ;;
  worker)
    exec spark-class org.apache.spark.deploy.worker.Worker \
      --cores "${WORKER_CORES:-2}" --memory "${WORKER_MEMORY:-5g}" --webui-port 8081 \
      "${SPARK_MASTER:-spark://spark-master:7077}" ;;
  job)
    exec sleep infinity ;;  # driver container: commands run with `docker compose exec job ...`
  *)
    exec "$@" ;;
esac
