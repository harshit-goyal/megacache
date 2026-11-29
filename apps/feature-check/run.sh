#!/bin/sh
# Run the MegaCache feature checks in one language or all of them.
#
#   apps/feature-check/run.sh [java|python|go|csharp|c|cpp|all]     (default: all)
#
# Needs python3 for the servers, plus the toolchain of each language run:
# a JDK 11+ for java, Go 1.20+ for go, the .NET SDK 8+ for csharp, a C99
# compiler for c, a C++17 compiler for cpp.
# Languages whose toolchain is missing are skipped when running "all".
set -eu

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
build="$here/build"
python="${MEGACACHE_PYTHON:-python3}"
mkdir -p "$build"

run_java() {
    rm -rf "$build/classes"
    mkdir -p "$build/classes"
    find "$root/sdk/java/src/main" "$here/java/src" -name '*.java' > "$build/sources.txt"
    javac --release 11 -d "$build/classes" @"$build/sources.txt"
    java -cp "$build/classes" io.megacache.featurecheck.FeatureCheck "$root"
}

run_python() {
    "$python" "$here/harness.py" -- "$python" "$here/python/feature_check.py"
}

run_go() {
    (cd "$here/go" && go build -o "$build/feature_check_go" .)
    "$python" "$here/harness.py" -- "$build/feature_check_go"
}

run_csharp() {
    DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 \
        dotnet build "$here/csharp" -c Release -v quiet -o "$build/csharp"
    "$python" "$here/harness.py" -- dotnet "$build/csharp/FeatureCheck.dll"
}

run_c() {
    "${CC:-cc}" -std=c99 -Wall -Wextra -Wpedantic -Werror -O1 -g -I"$root/sdk/c" \
        "$here/c/feature_check.c" "$root/sdk/c/megacache.c" -pthread -o "$build/feature_check_c"
    "$python" "$here/harness.py" -- "$build/feature_check_c"
}

run_cpp() {
    "${CXX:-c++}" -std=c++17 -Wall -Wextra -Wpedantic -Werror -O1 -g -I"$root/sdk/cpp" \
        "$here/cpp/feature_check.cpp" -pthread -o "$build/feature_check_cpp"
    "$python" "$here/harness.py" -- "$build/feature_check_cpp"
}

toolchain() {
    case "$1" in
        java) echo javac ;;
        python) echo "$python" ;;
        go) echo go ;;
        csharp) echo dotnet ;;
        c) echo "${CC:-cc}" ;;
        cpp) echo "${CXX:-c++}" ;;
    esac
}

target="${1:-all}"
case "$target" in
    java|python|go|csharp|c|cpp)
        "run_$target"
        ;;
    all)
        failed=""
        for language in java python go csharp c cpp; do
            if ! command -v "$(toolchain "$language")" > /dev/null 2>&1; then
                echo "== $language: SKIPPED ($(toolchain "$language") not found)"
                continue
            fi
            echo "== $language"
            if ! "run_$language"; then failed="$failed $language"; fi
            echo
        done
        if [ -n "$failed" ]; then
            echo "FAILED:$failed"
            exit 1
        fi
        echo "every language passed"
        ;;
    *)
        echo "usage: $0 [java|python|go|csharp|c|cpp|all]" >&2
        exit 2
        ;;
esac
