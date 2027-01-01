#!/usr/bin/env bash
# Publish the workspace to crates.io, in dependency order.
#
# Each crate's dependencies must be on the registry before it can be uploaded,
# so this publishes one crate at a time and waits for it to appear.
#
# crates.io accepts 5 brand-new crates at once and then one every 10 minutes, so
# the first release of all 9 takes about 40 minutes. When crates.io says to slow
# down, this waits and tries again. It is safe to rerun after a failure: crates
# already published at this version are skipped.
#
# Dry run by default. Publishing is irreversible: a version can be yanked but
# never deleted, and the name is claimed permanently.
#
#   scripts/publish.sh              # dry run: builds every package, uploads nothing
#   scripts/publish.sh --execute    # the real thing
#
# Authentication: `cargo login`, or set CARGO_REGISTRY_TOKEN. Needs Cargo 1.90
# or later for the dry run.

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

# Just over the 10 minutes crates.io takes to allow another new crate.
RATE_LIMIT_WAIT=620
RATE_LIMIT_TRIES=4

VERSION="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
echo "workspace version: ${VERSION}"

if ! $EXECUTE; then
  echo "DRY RUN — nothing will be published. Pass --execute to publish."
  echo
  # Packages all the crates and builds each from its package, using the other
  # packages in place of the ones that are not on the registry yet.
  cargo publish --workspace --locked --dry-run
  echo
  echo "dry run complete — nothing was published"
  exit 0
fi

# Refuse to publish a dirty or untagged tree: whatever goes to crates.io can
# never be withdrawn, so it must correspond to a commit that exists.
if [ -n "$(git status --porcelain)" ]; then
  echo "refusing to publish: the working tree has uncommitted changes" >&2
  exit 1
fi
if [ "$(git rev-parse -q --verify "refs/tags/v${VERSION}^{commit}")" != "$(git rev-parse HEAD)" ]; then
  echo "refusing to publish: HEAD is not tagged v${VERSION}. Tag the release first," >&2
  echo "so the published version maps to a commit anyone can check out." >&2
  exit 1
fi
echo "publishing from v${VERSION} ($(git rev-parse --short HEAD))"
echo

is_published() {
  curl -sf -m 10 -H "User-Agent: arangodb-data-tools-publish" \
    "https://crates.io/api/v1/crates/$1/${VERSION}" >/dev/null 2>&1
}

# Waits for a crate version to be served by the index, so the next crate can
# resolve it. Gives up rather than hanging forever.
wait_for() {
  local crate="$1" waited=0
  printf '  waiting for %s %s on the index' "$crate" "$VERSION"
  while [ "$waited" -lt 300 ]; do
    if is_published "$crate"; then
      echo " — available"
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

# Publishes one crate, waiting and retrying only when crates.io rate-limits it.
# Any other failure stops the run.
publish() {
  local crate="$1" try log
  log="$(mktemp)"
  for ((try = 1; try <= RATE_LIMIT_TRIES; try++)); do
    if cargo publish --locked -p "$crate" 2>&1 | tee "$log"; then
      rm -f "$log"
      return 0
    fi
    if ! grep -qiE 'published too many|429 too many requests' "$log"; then
      break
    fi
    if [ "$try" -lt "$RATE_LIMIT_TRIES" ]; then
      echo "  crates.io is limiting new crates; trying again in $((RATE_LIMIT_WAIT / 60)) minutes"
      sleep "$RATE_LIMIT_WAIT"
    fi
  done
  rm -f "$log"
  echo "  could not publish ${crate}; fix the cause and rerun to continue from here" >&2
  return 1
}

for crate in "${CRATES[@]}"; do
  echo "=== ${crate} ==="
  if is_published "$crate"; then
    echo "  already published at ${VERSION}, skipping"
  else
    publish "$crate"
    wait_for "$crate"
  fi
  echo
done

echo "all ${#CRATES[@]} crates published at ${VERSION}"
