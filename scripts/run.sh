#!/usr/bin/env bash
# Lance un script PySpark depuis le conteneur Jupyter (qui joue le rôle de Driver).
# Usage (depuis la machine hôte, à la racine du projet) :
#   docker compose exec jupyter bash /home/jovyan/work/scripts/run.sh \
#       /home/jovyan/work/spark/partie2_rdd.py
set -euo pipefail

export PYSPARK_SUBMIT_ARGS="--driver-memory ${DRIVER_MEMORY:-2g} pyspark-shell"
exec python "$@"
