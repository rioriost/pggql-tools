#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
jar="${TLA_JAR:-$work/tla2tools.jar}"
if [ ! -f "$jar" ]; then
    curl -fsSL --retry 3 https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar -o "$jar"
fi
printf '%s  %s\n' b6cd3c359d6b9f5ee8af6699fb8e0e87606cbbff644954fbe79fd8f4b68da6f7 "$jar" | shasum -a 256 -c -
jar="$(cd "$(dirname "$jar")" && pwd)/$(basename "$jar")"
cp formal/tla/Recovery.tla formal/tla/Review.tla formal/tla/Review.cfg "$work/"
cd "$work"
java -Xmx512m -cp "$jar" tlc2.TLC -workers 1 -config Review.cfg Review.tla
