#!/bin/sh
# SPDX-License-Identifier: MIT
#
# Smoke-test a built pggql-tools runtime container image.
#
# Usage:
#   CONTAINER=docker sh tools/test-runtime-image.sh <runtime-image-tag>

set -eu

container=${CONTAINER:-docker}
if [ "$#" -lt 1 ] || [ -z "$1" ]; then
    printf 'Usage: %s <runtime-image-tag>\n' "$0" >&2
    exit 1
fi

image=$1
shift

version_out=$("$container" run --rm "$@" "$image" version)
printf '%s\n' "$version_out" | grep -q '"command": "version"' || {
    printf 'Missing "command": "version" in version output:\n%s\n' "$version_out" >&2
    exit 1
}
printf '%s\n' "$version_out" | grep -q '"apiVersion": "pggql.tools/v1alpha1"' || {
    printf 'Missing "apiVersion": "pggql.tools/v1alpha1" in version output:\n%s\n' "$version_out" >&2
    exit 1
}

help_out=$("$container" run --rm "$@" "$image" --help)
for subcmd in plan load status resume verify publish version; do
    printf '%s\n' "$help_out" | grep -q "$subcmd" || {
        printf 'Missing subcommand "%s" in --help output:\n%s\n' "$subcmd" "$help_out" >&2
        exit 1
    }
done

printf 'Runtime image smoke check passed for %s\n' "$image"
