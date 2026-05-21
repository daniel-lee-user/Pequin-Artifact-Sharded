#!/usr/bin/env bash

set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 <directory>"
  exit 1
fi

ROOT_DIR="$1"

if [[ ! -d "$ROOT_DIR" ]]; then
  echo "Error: '$ROOT_DIR' is not a directory"
  exit 1
fi

find "$ROOT_DIR" -type f -name "*stderr-0.log" | while read -r file; do
  stats_file="${file/-stderr-0.log/-stats-0.json}"

  # Print if:
  # - "samples" is missing
  # - OR "panic" exists (case-insensitive)
  # - OR matching stats file does not exist
  if ! grep -q "samples" "$file" || \
     grep -qi "panic" "$file" || \
     [[ ! -f "$stats_file" ]]; then
    echo "$file"
  fi
done