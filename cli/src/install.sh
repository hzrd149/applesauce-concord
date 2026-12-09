#!/bin/sh
# Install from a GitHub Release. Also embedded in `concord update`.
set -eu
repo=https://github.com/hzrd149/applesauce-concord
method=${1:-binary}
case "$(uname -s)" in
  Linux) os=linux ;;
  Darwin) os=darwin ;;
  *) echo "Concord requires Linux or macOS." >&2; exit 1 ;;
esac
case "$(uname -m)" in
  x86_64|amd64) arch=x64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) echo "Unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac
tag=${CONCORD_VERSION:-}
if [ -z "$tag" ]; then
  url=$(curl -fsSL -o /dev/null -w '%{url_effective}' "$repo/releases/latest")
  tag=${url##*/}
fi
if ! printf '%s\n' "$tag" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$'; then
  echo "Expected a stable version tag, got: $tag" >&2; exit 1
fi
base=$repo/releases/download/$tag
asset=concord-$os-$arch
case "$method" in
  npm) exec npm install --global "$base/$asset.tgz" ;;
  bun) exec bun add --global "$base/$asset.tgz" ;;
  binary) ;;
  *) echo "Expected binary, npm or bun, got: $method" >&2; exit 1 ;;
esac
dest=${2:-${CONCORD_INSTALL_DIR:-$HOME/.local/bin}/concord}
dir=$(dirname "$dest")
mkdir -p "$dir"
# Stage beside the destination so a failed download leaves the current executable intact.
tmp=$(mktemp -d "$dir/.concord-install.XXXXXXXX")
trap 'rm -f "$tmp/$asset" "$tmp/checksum"; rmdir "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
curl -fsSL "$base/$asset" -o "$tmp/$asset"
curl -fsSL "$base/$asset.sha256" -o "$tmp/checksum"
(
  cd "$tmp"
  if command -v sha256sum >/dev/null; then
    sha256sum -c checksum
  else
    shasum -a 256 -c checksum
  fi
) >&2
chmod 755 "$tmp/$asset"
mv -f "$tmp/$asset" "$dest"
echo "Installed concord $tag at $dest" >&2
