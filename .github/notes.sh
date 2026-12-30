#!/bin/sh
# The section of CHANGELOG.md for a version: notes.sh v0.1.0. For a trial version (v0.1.0-rc1) "Unreleased" will do.
v=${1#v}
cd "$(dirname "$0")/.." || exit 1
section() { awk -v h="## $1" 'index($0, "## ") == 1 { on = ($0 == h || index($0, h " ") == 1); next } on' CHANGELOG.md; }
t=$(section "$v")
case "$v" in *-*) [ -n "$t" ] || t=$(section Unreleased);; esac
[ -n "$t" ] || { echo "CHANGELOG.md has nothing about $v" >&2; exit 1; }
echo "$t"
