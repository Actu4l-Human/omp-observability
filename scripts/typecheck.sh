#!/usr/bin/env bash
# Typecheck against integrity-pinned SDK types without running dependency scripts.
set -euo pipefail
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
archive=$root/package.tgz
registry=https://registry.npmjs.org
# Read the published type packages, not the dependency graph of the OMP CLI.
# Check each registry integrity before extraction; do not run package lifecycle hooks.
while read -r name version integrity; do
  base=${name##*/}
  # Do not redirect package downloads to a different registry.
  status=$(curl --disable --fail --silent --show-error --proto '=https' --max-time 120 \
    --retry 2 --output "$archive" --write-out '%{response_code}' "$registry/$name/-/$base-$version.tgz")
  [[ $status = 200 ]] || { printf 'Registry returned HTTP %s for %s@%s\n' "$status" "$name" "$version" >&2; exit 1; }
  actual=$(openssl dgst -sha512 -binary "$archive" | openssl base64 -A)
  if [[ $actual != "$integrity" ]]; then
    printf 'SDK tarball integrity mismatch: %s@%s\n' "$name" "$version" >&2
    exit 1
  fi
  dest=$root/node_modules/$name
  mkdir -p -- "$dest"
  tar -xzf "$archive" --strip-components=1 --no-same-owner --no-same-permissions -C "$dest"
done < "$(dirname -- "${BASH_SOURCE[0]}")/sdk-pins.txt"

cp index.ts package.json "$root/"
cd "$root"
node node_modules/typescript/bin/tsc --strict --noEmit --skipLibCheck --allowImportingTsExtensions \
  --resolveJsonModule --module nodenext --moduleResolution nodenext --target esnext --types node index.ts
