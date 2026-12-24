#!/usr/bin/env bash
# Rebuild the Swedish Bolagsverket index and replace the `bolagsverket-index`
# release asset that production downloads at boot.
#
#   backend/scripts/refresh_bolagsverket_index.sh             # build + upload
#   backend/scripts/refresh_bolagsverket_index.sh --no-upload # build only
#
# Run it on a home connection: the firewall in front of Bolagsverket's bulk
# file refuses cloud addresses, GitHub's runners among them. The register
# replaces the file every Monday; weekly is plenty, the probe flags an index
# older than 21 days, and every card shows the date of the file it was read
# from. It downloads about 250 MB.
#
# Needs: python3 (standard library only, no venv) and, to upload, the `gh`
# CLI logged in to an account that can write releases on
# StephenAbbott/opencheck. The upload goes through replace_release_asset.sh,
# which never leaves the release without the asset (Phase 302).
#
# macOS bash 3.2-safe: no heredoc inside $( ), no mapfile, no ${x,,}.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=${GITHUB_REPOSITORY:-StephenAbbott/opencheck}
tag=bolagsverket-index
asset=bolagsverket.sqlite.gz
upload=1
if [[ "${1:-}" == "--no-upload" ]]; then
  upload=0
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/bolagsverket.XXXXXX")
echo "building in $work"

# Exit 2 = the builder refused its input (a refusal page, a short or
# malformed file): nothing is uploaded and the release keeps last week's index.
python3 "$here/build_bolagsverket_index.py" --out "$work/bolagsverket.sqlite" --gzip

size=$(wc -c <"$work/$asset" | tr -d ' ')
echo "built $work/$asset ($size bytes)"

if [[ "$upload" == "0" ]]; then
  echo "--no-upload: leaving $work/$asset in place"
  exit 0
fi

if ! command -v gh >/dev/null 2>&1; then
  echo "gh is not installed; the index is at $work/$asset — upload it with:" >&2
  echo "  GITHUB_REPOSITORY=$repo $here/replace_release_asset.sh $tag $work/$asset $asset" >&2
  exit 1
fi

if ! gh release view "$tag" --repo "$repo" >/dev/null 2>&1; then
  echo "creating release $tag"
  gh release create "$tag" --repo "$repo" --latest=false --title "Sweden Bolagsverket index" \
    --notes "An index of the organisations registered with Bolagsverket (the Swedish Companies Registration Office), without sole traders, built from its open bulk file by backend/scripts/refresh_bolagsverket_index.sh. Downloaded by the backend at boot (BOLAGSVERKET_DB_URL)."
fi

GH_REPO="$repo" GITHUB_REPOSITORY="$repo" "$here/replace_release_asset.sh" "$tag" "$work/$asset" "$asset"
echo "uploaded $asset to $repo release $tag; production picks it up on its next boot"
echo "the build directory $work can be deleted"
