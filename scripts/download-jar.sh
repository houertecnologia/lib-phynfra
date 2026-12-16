#!/bin/bash
# Pre-warm the jar cache (Docker image build): Maven packages + URL jars declared in phynfra/apache/spark.py (PACKAGES, JARS)
# Input:  PHYNFRA_IVY - cache directory (default: ~/.phynfra/ivy)
# Output: $PHYNFRA_IVY/cache (Ivy) and $PHYNFRA_IVY/jars (jars)

set -euo pipefail

export PHYNFRA_IVY="${PHYNFRA_IVY:-$HOME/.phynfra/ivy}"

echo "[$(date -u +%FT%TZ)] start - cache: $PHYNFRA_IVY"

python -c "from phynfra.apache.spark import Spark; Spark('download-jar', profile = 'vanilla').stop()"

echo "[$(date -u +%FT%TZ)] end - $(ls "$PHYNFRA_IVY/jars" | wc -l) jars, $(du -sh "$PHYNFRA_IVY" | cut -f1)"
