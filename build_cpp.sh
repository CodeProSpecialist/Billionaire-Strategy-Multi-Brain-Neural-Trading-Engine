#!/usr/bin/env bash
# Compile the C++23 NYSE Trading Floor analysis library; no package installs or root needed.
set -euo pipefail
cd "$(dirname "$0")"
CXX=${CXX:-g++}
command -v "$CXX" >/dev/null || { echo "Install a C++23 compiler (GCC 13+ recommended), then retry." >&2; exit 2; }
mkdir -p cpp/build
src=cpp/stock_engine.cpp
out=cpp/build/libstock_engine.so
signature=$( { "$CXX" --version; sha256sum "$src" build_cpp.sh; printf '%s\n' 'c++23 -O3 -ffp-contract=off'; } | sha256sum | cut -d' ' -f1 )
if [[ ! -f "$out" || "$src" -nt "$out" || ! -f cpp/build/.compiler || $(<cpp/build/.compiler) != "$signature" ]]; then
  echo '[build] Compiling native C++23 stock analysis engine...' >&2
  tmp=$(mktemp cpp/build/libstock_engine.XXXXXX)
  trap 'rm -f "$tmp"' EXIT
  "$CXX" -std=c++23 -O3 -Wall -Wextra -Wpedantic -ffp-contract=off -fPIC -shared "$src" -o "$tmp"
  mv -f "$tmp" "$out"
  printf '%s\n' "$signature" > cpp/build/.compiler
fi
