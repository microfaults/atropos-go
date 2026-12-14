#!/usr/bin/env bash
# Prints one version's section of the changelog, for release.yml (the release
# notes) and release-preview.yml (which only asks whether it exists).
#
#   changelog-section.sh <vX.Y.Z> [CHANGELOG.md]
#
# The section starts after a heading whose second word is the version
# ("## v0.2.0" or "## v0.2.0 — 2026-12-14") and ends before the next "## "
# heading. Exits 1 when there is no such heading.
set -euo pipefail

if [ $# -lt 1 ] || [ $# -gt 2 ]; then
  echo "usage: $0 <vX.Y.Z> [CHANGELOG.md]" >&2
  exit 2
fi

awk -v version="$1" '
  /^## / {
    if (found) exit
    if ($2 == version) found = 1
    next
  }
  found && !started && /^[[:space:]]*$/ { next }
  found { started = 1; print }
  END { exit found ? 0 : 1 }
' "${2:-CHANGELOG.md}"
