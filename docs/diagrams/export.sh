#!/usr/bin/env bash
# Export the project Mermaid diagrams to SVG and PNG.
# Usage: ./export.sh
# Requires either the Mermaid CLI (`mmdc`) or Docker, plus Pillow for the
# final width normalization of the three submission diagrams.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$ROOT/../.." && pwd)"
OUT="$ROOT/exports"
mkdir -p "$OUT"

# name:render-size-for-png (px, longest dimension)
DIAGRAMS=(
  "system-architecture:4800"
  "dfd-level-0:2200"
  "dfd-level-1:3600"
  "sequence-diagram:2800"
  "activity-diagram:3200"
  "component-diagram:2800"
  "state-diagram:2400"
  "erd:4800"
  "live-dashboard-wireframe:4800"
)

# These submission diagrams are normalized to exactly 2400 px wide.
WIDE_2400=("system-architecture" "erd" "live-dashboard-wireframe")

PYTHON="${PYTHON:-python3}"
if [[ -x "$PROJECT_ROOT/.venv/bin/python" ]]; then
  PYTHON="$PROJECT_ROOT/.venv/bin/python"
fi

resize_width_2400() {
  local png="$1"
  "$PYTHON" - "$png" <<'PY'
import sys
from PIL import Image

path = sys.argv[1]
image = Image.open(path).convert("RGB")
if image.width != 2400:
    image = image.resize((2400, round(image.height * 2400 / image.width)), Image.LANCZOS)
    image.save(path, optimize=True)
PY
}

render() {
  local name="$1"
  local size="$2"
  local input="$ROOT/$name.mmd"
  local svg="$OUT/$name.svg"
  local png="$OUT/$name.png"

  if command -v mmdc >/dev/null 2>&1; then
    mmdc -i "$input" -o "$svg" --size 2400
    mmdc -i "$input" -o "$png" -b white --size "$size"
  elif command -v docker >/dev/null 2>&1; then
    local image="${MERMAID_IMAGE:-minlag/mermaid-cli:latest}"
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
      -v "$ROOT:/data" "$image" \
      -i "/data/$name.mmd" -o "/data/exports/$name.svg" --size 2400
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
      -v "$ROOT:/data" "$image" \
      -i "/data/$name.mmd" -o "/data/exports/$name.png" -b white --size "$size"
  else
    echo "error: install the Mermaid CLI (mmdc) or Docker" >&2
    exit 1
  fi

  for wide in "${WIDE_2400[@]}"; do
    if [[ "$wide" == "$name" ]]; then
      resize_width_2400 "$png"
      break
    fi
  done
}

for entry in "${DIAGRAMS[@]}"; do
  name="${entry%%:*}"
  size="${entry##*:}"
  echo "==> $name"
  render "$name" "$size"
done

echo "Exports written to $OUT"
