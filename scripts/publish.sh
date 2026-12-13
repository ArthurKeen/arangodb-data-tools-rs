#!/usr/bin/env bash
# Publish the workspace to crates.io, in dependency order.
#
# A workspace cannot be published in one go: each crate's dependencies must
# already exist on the registry before it can be packaged, and the index takes
# a little while to serve a crate after it is accepted. So this publishes one
# crate at a time and waits for each to appear before starting the next.
#
# Dry run by default. Publishing is irreversible: a version can be yanked but
# never deleted, and the name is claimed permanently.
#
#   scripts/publish.sh              # dry run, publishes nothing
#   scripts/publish.sh --execute    # the real thing
#
# Authentication: `cargo login`, or set CARGO_REGISTRY_TOKEN.

set -euo pipefail

EXECUTE=false
[ "${1:-}" = "--execute" ] && EXECUTE=true

# Dependency order: a crate appears after everything it depends on.
CRATES=(
  arangodb-tools-core
  arangodb-client
  arangodb-storage
  arangodb-dump
  arangodb-export
  arangodb-import
  arangodb-rdf
  arangodb-restore
  arangodb-tools-cli
)

VERSION="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
echo "workspace version: ${VERSION}"
$EXECUTE || echo "DRY RUN — nothing will be published. Pass --execute to publish."
echo

# Refuse to publish a dirty or untagged tree: whatever goes to crates.io can
# never be withdrawn, so it must correspond to a commit that exists.
if $EXECUTE; then
  if [ -n "$(git status --porcelain)" ]; then
    echo "refusing to publish: the working tree has uncommitted changes" >&2
    exit 1
  fi
  if ! git describe --exact-match --tags HEAD >/dev/null 2>&1; then
    echo "refusing to publish: HEAD is not tagged. Tag the release first," >&2
    echo "so the published version maps to a commit anyone can check out." >&2
    exit 1
  fi
  echo "publishing from $(git describe --exact-match --tags HEAD) ($(git rev-parse --short HEAD))"
  echo
fi

# Waits for a crate version to be served by the index, so the next crate can
# resolve it. Gives up rather than hanging forever.
wait_for() {
  local crate="$1" version="$2" waited=0
  printf '  waiting for %s %s on the index' "$crate" "$version"
  while [ "$waited" -lt 300 ]; do
    if curl -sf -m 10 -H "User-Agent: arangodb-data-tools-publish" \
        "https://crates.io/api/v1/crates/${crate}/${version}" >/dev/null 2>&1; then
      echo " — available"
      # The index can lag the API; let cargo refresh before the next package.
      cargo update --dry-run >/dev/null 2>&1 || true
      return 0
    fi
    printf '.'
    sleep 10
    waited=$((waited + 10))
  done
  echo
  echo "  gave up after ${waited}s; check https://crates.io/crates/${crate}" >&2
  return 1
}

for crate in "${CRATES[@]}"; do
  echo "=== ${crate} ==="
  if $EXECUTE; then
    cargo publish -p "$crate"
    wait_for "$crate" "$VERSION"
  else
    # Only the first crate can be verified before anything is published; the
    # rest depend on crates that are not on the registry yet, so cargo cannot
    # resolve them and a dry run would fail for that reason alone.
    if [ "$crate" = "${CRATES[0]}" ]; then
      cargo publish --dry-run -p "$crate"
    else
      echo "  skipped: depends on crates not yet published, so it cannot be"
      echo "  dry-run until they are. It will be verified during the real run."
    fi
  fi
  echo
done

$EXECUTE && echo "all ${#CRATES[@]} crates published at ${VERSION}" \
         || echo "dry run complete — nothing was published"
