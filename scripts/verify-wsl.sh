#!/usr/bin/env bash
set -euo pipefail

repository="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
node_version="v24.19.0"

case "$(uname -m)" in
    x86_64) node_arch="x64" ;;
    aarch64|arm64) node_arch="arm64" ;;
    *) printf ''unsupported WSL architecture: %s\n'' "$(uname -m)" >&2; exit 1 ;;
esac

tools_dir="$repository/.tools"
node_dir="$tools_dir/node-$node_version-linux-$node_arch"
workspace="$tools_dir/wsl-workspace"
archive="node-$node_version-linux-$node_arch.tar.xz"
download_base="https://nodejs.org/dist/$node_version"

if [[ ! -x "$node_dir/bin/node" ]]; then
    mkdir -p "$tools_dir"
    curl --fail --location --output "$tools_dir/$archive" "$download_base/$archive"
    curl --fail --location --output "$tools_dir/SHASUMS256.txt" "$download_base/SHASUMS256.txt"
    (
        cd "$tools_dir"
        grep "  $archive\$" SHASUMS256.txt | sha256sum --check
        tar --extract --xz --file "$archive"
    )
fi

export PATH="$node_dir/bin:$PATH"
node --version

if [[ "$workspace" != "$repository/.tools/wsl-workspace" ]]; then
    printf ''refusing to replace unexpected workspace: %s\n'' "$workspace" >&2
    exit 1
fi

rm -rf -- "$workspace"
mkdir -p "$workspace"
cp "$repository/package.json" "$repository/package-lock.json" "$repository/tsconfig.json" "$workspace/"
cp -R "$repository/src" "$repository/tests" "$workspace/"
ln -sfn "$repository/../Yuumi" "$tools_dir/Yuumi"
ln -sfn "$repository/../yuumi-spec" "$tools_dir/yuumi-spec"

cd "$workspace"
npm ci
npm test
