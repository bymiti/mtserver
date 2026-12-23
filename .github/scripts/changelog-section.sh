#!/bin/sh
# Prints the section of CHANGELOG.md for one version, without its heading:
#
#	changelog-section.sh 0.2.0-alpha.1 [CHANGELOG.md]
#
# Fails when there is no such section or it is empty.
set -eu

version=${1:?usage: changelog-section.sh version [file]}
file=${2:-CHANGELOG.md}

section=$(awk -v version="$version" '
	/^## / { found = ($2 == version); next }
	found
' "$file")
if [ -z "$(printf %s "$section" | tr -d '[:space:]')" ]; then
	echo "$file has no section for $version" >&2
	exit 1
fi
printf '%s\n' "$section" | sed '/./,$!d'
