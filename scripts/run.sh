#!/usr/bin/env bash
# Lance un script PySpark depuis le conteneur Jupyter (qui joue le rôle de Driver).
# Usage (depuis la machine hôte, à la racine du projet) :
#   docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
#       /home/jovyan/work/spark/partie2_rdd.py
set -euo pipefail

export SPARK_HOME="${SPARK_HOME:-/usr/local/spark}"
export PYTHONPATH="${SPARK_HOME}/python:${SPARK_HOME}/python/lib/py4j-0.10.9.7-src.zip${PYTHONPATH:+:${PYTHONPATH}}"
export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY:-2g} pyspark-shell"
exec /opt/conda/envs/py38/bin/python "$@"
