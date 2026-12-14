#!/usr/bin/env bash
# Tests the release scripts: next-version.sh, check-module-major.sh and
# changelog-section.sh. Run from anywhere; exits non-zero on a failure.
set -uo pipefail
dir="$(dirname "$0")"
next="$dir/next-version.sh"
module="$dir/check-module-major.sh"
section="$dir/changelog-section.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail=0

check() { # <want> <got> <what>
  if [ "$1" != "$2" ]; then
    echo "FAIL $3: want '$1', got '$2'"
    fail=1
  fi
}

passes() { # <what> <command...>
  local what=$1
  shift
  if ! "$@" >/dev/null 2>&1; then
    echo "FAIL accepts: $what"
    fail=1
  fi
}

rejects() { # <what> <command...>
  local what=$1
  shift
  if "$@" >/dev/null 2>&1; then
    echo "FAIL rejects: $what"
    fail=1
  fi
}

# --- next-version.sh
check v0.1.0 "$(bash "$next" v0.0.9 minor)" "minor resets patch"
check v1.0.0 "$(bash "$next" v0.12.3 major)" "major resets minor and patch"
check v0.12.4 "$(bash "$next" v0.12.3 patch)" "patch"
check v0.1.0 "$(bash "$next" v0.0.0 minor)" "first release"
check v10.0.0 "$(bash "$next" v9.9.9 major)" "two-digit major"

check minor "$(printf 'bug\ndocumentation\n' | bash "$next" --bump-from-labels)" "no release label"
check minor "$(printf '' | bash "$next" --bump-from-labels)" "no labels"
check major "$(printf 'bug\nrelease:major\n' | bash "$next" --bump-from-labels)" "major label"
check patch "$(printf 'release:patch\n' | bash "$next" --bump-from-labels)" "patch label"
check major "$(printf 'release:patch\nrelease:major\n' | bash "$next" --bump-from-labels)" "major beats patch"
check skip "$(printf 'release:major\nrelease:skip\n' | bash "$next" --bump-from-labels)" "skip beats major"
check minor "$(printf 'xrelease:major\n' | bash "$next" --bump-from-labels)" "whole-line match only"

for bad in "0.1.0 minor" "v1.2 minor" "v1.2.3 huge" "v1.2.3" "v0.0.9-alpha.1 minor"; do
  # shellcheck disable=SC2086
  rejects "next-version '$bad'" bash "$next" $bad
done

# --- check-module-major.sh
printf 'module example.com/org/lib\n\ngo 1.27\n' > "$tmp/plain.mod"
printf 'module example.com/org/lib/v2\n\ngo 1.27\n' > "$tmp/v2.mod"
printf 'go 1.27\n' > "$tmp/none.mod"

passes "v0 on a plain path" bash "$module" v0.2.0 "$tmp/plain.mod"
passes "v1 on a plain path" bash "$module" v1.0.0 "$tmp/plain.mod"
passes "v2 on a /v2 path" bash "$module" v2.0.0 "$tmp/v2.mod"
passes "v2 minor on a /v2 path" bash "$module" v2.4.1 "$tmp/v2.mod"
rejects "v2 on a plain path" bash "$module" v2.0.0 "$tmp/plain.mod"
rejects "v3 on a /v2 path" bash "$module" v3.0.0 "$tmp/v2.mod"
rejects "v1 on a /v2 path" bash "$module" v1.5.0 "$tmp/v2.mod"
rejects "a go.mod without a module line" bash "$module" v0.1.0 "$tmp/none.mod"
rejects "a version that is not vX.Y.Z" bash "$module" 1.0.0 "$tmp/plain.mod"

# --- changelog-section.sh
cat > "$tmp/CHANGELOG.md" <<'EOF'
# Changelog

## Unreleased

- not out yet

## v0.2.0 — 2026-12-14

### Added

- one
- two

## v0.1.0

- first
EOF

check "### Added

- one
- two" "$(bash "$section" v0.2.0 "$tmp/CHANGELOG.md")" "section with a dated heading"
check "- first" "$(bash "$section" v0.1.0 "$tmp/CHANGELOG.md")" "last section"
rejects "a version with no heading" bash "$section" v0.3.0 "$tmp/CHANGELOG.md"
rejects "a prefix of a version" bash "$section" v0.2 "$tmp/CHANGELOG.md"

[ "$fail" -eq 0 ] && echo "release scripts: ok"
exit "$fail"
