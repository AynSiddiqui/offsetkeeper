#!/usr/bin/env bash
# Usage: release.sh preflight|publish. Fails closed; publish acts on one release id.
set -euo pipefail
export TAG=$GITHUB_REF_NAME

# Exact ref names only: ls-remote patterns also match nested refs by suffix.
check_tag() {
  local refs remote head
  refs=$(git ls-remote origin "refs/tags/$TAG" "refs/tags/$TAG^{}")
  remote=$(awk -v r="refs/tags/$TAG" '$2 == r "^{}" {p = $1} $2 == r {d = $1} END {print p != "" ? p : d}' <<<"$refs")
  head=$(git rev-parse HEAD)
  [ "$remote" = "$head" ] || { echo "tag $TAG is at '$remote' on origin, HEAD is $head"; exit 1; }
}

# Every release for the tag, drafts included, one JSON object each.
releases() {
  gh api --paginate "repos/$GITHUB_REPOSITORY/releases" --jq '.[] | select(.tag_name == env.TAG)'
}

case $1 in
preflight)
  check_tag
  found=$(releases)
  jq -es 'length <= 1 and all(.draft == true)' <<<"$found" >/dev/null ||
    { echo "$TAG is already published or has several drafts"; exit 1; }
  ;;
publish)
  found=$(releases)
  jq -es 'length == 1 and .[0].draft == true' <<<"$found" >/dev/null ||
    { echo "expected exactly one draft release for $TAG"; exit 1; }
  id=$(jq -r .id <<<"$found")
  # checksums.txt is an asset too, so it is expected alongside the archives it lists.
  want=$({ cat dist/checksums.txt; (cd dist && sha256sum checksums.txt); } | awk '{print $2 " sha256:" $1}' | sort)
  got=$(jq -r '.assets[] | .name + " " + .digest' <<<"$found" | sort)
  diff <(echo "$want") <(echo "$got") || { echo "release assets differ from this build"; exit 1; }
  check_tag
  gh api -X PATCH "repos/$GITHUB_REPOSITORY/releases/$id" -F draft=false >/dev/null
  echo "published release $id for $TAG"
  ;;
*) echo "usage: $0 preflight|publish"; exit 2 ;;
esac
