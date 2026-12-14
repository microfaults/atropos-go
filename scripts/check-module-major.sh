#!/usr/bin/env bash
# Checks that a release version suits the module path, for release.yml.
#
#   check-module-major.sh <vX.Y.Z> [go.mod]
#
# Go accepts v0 and v1 only on a module path without a major suffix, and v2
# or later only on a path that ends in /v2, /v3, ... A tag that breaks the
# rule can never be required by a consumer, and a tag cannot be taken back
# once the module proxy has seen it, so the release stops here instead.
set -euo pipefail

if [ $# -lt 1 ] || [ $# -gt 2 ]; then
  echo "usage: $0 <vX.Y.Z> [go.mod]" >&2
  exit 2
fi
if [[ ! $1 =~ ^v([0-9]+)\.[0-9]+\.[0-9]+$ ]]; then
  echo "not a vX.Y.Z version: $1" >&2
  exit 2
fi
major=${BASH_REMATCH[1]}
gomod=${2:-go.mod}

path=$(awk '$1 == "module" { print $2; exit }' "$gomod")
if [ -z "$path" ]; then
  echo "no module line in $gomod" >&2
  exit 2
fi

suffix=
if [[ $path =~ /v([0-9]+)$ ]]; then
  suffix=${BASH_REMATCH[1]}
fi

if [ "$major" -le 1 ]; then
  if [ -n "$suffix" ]; then
    echo "$1 cannot be released from module path $path: v0 and v1 take no /vN suffix." >&2
    exit 1
  fi
elif [ "$suffix" != "$major" ]; then
  echo "$1 cannot be released from module path $path: Go needs the path to end in /v$major." >&2
  echo "Rename the module (go.mod and every import) in the same pull request, or use a smaller bump." >&2
  exit 1
fi
