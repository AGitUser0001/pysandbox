#!/bin/sh
set -eu

cd "$(dirname "$0")"
uv run componentize-py \
  -d ../rust/pysandbox-sandboxd/wit \
  -w python \
  --bindings-module wit_world \
  componentize main \
  -p src \
  -o pysandbox.wasm
