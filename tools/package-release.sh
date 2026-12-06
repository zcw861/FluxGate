#!/usr/bin/env bash
set -euo pipefail
umask 022

if (( $# > 2 )); then
    echo "Usage: bash tools/package-release.sh [revision] [output-directory]" >&2
    exit 2
fi

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
revision=$(git -C "$root" rev-parse --verify --end-of-options "${1:-HEAD}^{commit}")
source_date=$(git -C "$root" show -s --format=%ct "$revision")
destination=${2:-"$root/out/releases"}
mkdir -p -- "$destination"
destination=$(cd "$destination" && pwd)
bundle="fluxgate-${revision:0:12}-linux-$(uname -m)"
if [[ -e "$destination/$bundle" ]]; then
    echo "Release already exists: $destination/$bundle" >&2
    exit 1
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/fluxgate-build.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
result=$(mktemp -d "$destination/.fluxgate-publish.XXXXXX")
trap 'rm -rf -- "$work" "$result"' EXIT
source="$work/source"
build="$work/build"
payload="$work/$bundle"
mkdir -p -- "$source" "$payload"
git -C "$root" archive "$revision" | tar -xf - -C "$source"

export SOURCE_DATE_EPOCH="$source_date"
# Log macros include __FILE__. Keep temporary build paths out of distributed binaries.
CXXFLAGS="${CXXFLAGS:-} \"-ffile-prefix-map=$source=.\"" \
    cmake -S "$source" -B "$build" -DCMAKE_BUILD_TYPE=Release
cmake --build "$build" --parallel "${FLUXGATE_BUILD_JOBS:-4}"
ctest --test-dir "$build" --output-on-failure
cmake --install "$build" --prefix "$payload"

if [[ -d "$source/deploy" ]]; then
    cp -R -- "$source/deploy" "$payload/"
fi
if [[ -f "$source/docs/部署与运维.md" ]]; then
    cp -- "$source/docs/部署与运维.md" "$payload/"
fi

printf '%s\n' "$revision" > "$payload/REVISION"
(
    cd "$payload"
    printf 'source_commit=%s\n' "$revision"
    printf 'build_type=Release\n'
    sed -n '/^CMAKE_CXX_COMPILER:/p' "$build/CMakeCache.txt"
    uname -sm
) > "$payload/BUILD-INFO"
(cd "$payload" && sha256sum bin/fluxgate > SHA256SUMS)

tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$source_date" \
    -C "$work" -cf - "$bundle" | gzip -n > "$result/$bundle.tar.gz"
(cd "$result" && sha256sum "$bundle.tar.gz" > "$bundle.tar.gz.sha256")
mv -T -- "$result" "$destination/$bundle"
printf '%s\n' "$destination/$bundle/$bundle.tar.gz"
