#!/usr/bin/env bash
set -euo pipefail

DATASET="${1:-trainticket}"
EXTRA_ARGS=("${@:2}")
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${ROOT_DIR}"

python -m vae.main \
  --trainpath "./${DATASET}/training.txt" \
  --normalpath "./${DATASET}/test_normal.txt" \
  --abnormalpath "./${DATASET}/test_abnormal.txt" \
  --outputpath "${DATASET}_score" \
  -c flow_type=rnvp \
  "${EXTRA_ARGS[@]}"
