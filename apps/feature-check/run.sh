#!/bin/sh
# Compile the Java SDK and the feature-check app, then run every check.
# Requires a JDK (11 or newer) and python3 on PATH.
set -eu

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
classes="$here/build/classes"

rm -rf "$classes"
mkdir -p "$classes"
find "$root/sdk/java/src/main" "$here/src" -name '*.java' > "$here/build/sources.txt"
javac --release 11 -d "$classes" @"$here/build/sources.txt"
exec java -cp "$classes" io.megacache.featurecheck.FeatureCheck "$root"
