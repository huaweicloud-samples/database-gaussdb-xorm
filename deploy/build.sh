#!/usr/bin/env bash
set -euo pipefail

if (( $# > 1 )); then
  echo "Usage: $0 [output-binary]" >&2
  exit 2
fi

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
output="${1:-$repo_root/bin/gaussdb-xorm-check}"
if [[ "$output" != /* ]]; then
  output="$PWD/$output"
fi

mkdir -p -- "$(dirname -- "$output")"
cd -- "$repo_root"
CGO_ENABLED=0 go build -trimpath -o "$output" ./examples/basic
printf 'Built %s\n' "$output"
