#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

if [[ $(uname -s) != Linux ]]; then
  printf '%s\n' 'The pinned CI WASM toolchain requires Linux.' >&2
  exit 1
fi

version=0.2.130
architecture=$(uname -m)
case "$architecture" in
  x86_64) sha256=9687f3bb551b9f66f37ed32a40d7913a00f7962db653054e56857bc306c3227f ;;
  aarch64) sha256=99ffc93ce80081b91632e2b539b782821a8f3439ab0fddc645287462b2f55d3d ;;
  *)
    printf 'No pinned wasm-bindgen binary for Linux %s.\n' "$architecture" >&2
    exit 1
    ;;
esac

rustup toolchain install 1.98.1 --profile minimal --target wasm32-unknown-unknown
rustup override set 1.98.1

archive_name="wasm-bindgen-$version-$architecture-unknown-linux-musl"
download_dir=$(mktemp -d "${RUNNER_TEMP:?}/mantis-wasm-download.XXXXXXXX")
trap 'rm -rf -- "$download_dir"' EXIT
curl --fail --silent --show-error --location --retry 3 \
  "https://github.com/wasm-bindgen/wasm-bindgen/releases/download/$version/$archive_name.tar.gz" \
  -o "$download_dir/tool.tar.gz"
printf '%s  %s\n' "$sha256" "$download_dir/tool.tar.gz" | sha256sum -c -
tar -xzf "$download_dir/tool.tar.gz" -C "$download_dir" --strip-components=1 "$archive_name/wasm-bindgen"
test "$("$download_dir/wasm-bindgen" --version)" = "wasm-bindgen $version"

bin_dir="$RUNNER_TEMP/mantis-wasm-bin"
mkdir -p "$bin_dir"
install -m 0755 "$download_dir/wasm-bindgen" "$bin_dir/wasm-bindgen"
printf '%s\n' "$bin_dir" >> "${GITHUB_PATH:?}"
