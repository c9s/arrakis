#!/usr/bin/env bash
# Upgrades the arrakis release to a commit's images and chart, checks that it
# works (verify.py), and goes back to the previous revision when it does not.
#
#   deploy/kubernetes/deploy.sh <commit>
#
# Run from a checkout of that commit with history, with the cluster as the
# current kubectl context. The release must exist already: its own values
# (hostnames, sizes, ...) live in the cluster and are kept; only the image
# tags change, and only the ones whose sources changed since the running
# image, so a web or docs commit does not restart the market data feeds.
set -euo pipefail

commit=$(git rev-parse --verify "$1^{commit}")
release=${RELEASE:-arrakis}
namespace=${NAMESPACE:-arrakis}
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../.."

tag_of() { helm get values "$release" -n "$namespace" --all -o json | jq -r ".$1.tag"; }

# next_tag <running tag> <paths...>: the commit's tag if the paths changed since, else the running one.
next_tag() {
  local running=$1 base=${1#sha-}
  shift
  if git rev-parse --quiet --verify "$base^{commit}" > /dev/null && git diff --quiet "$base" "$commit" -- "$@"; then
    echo "$running"
  else
    echo "sha-${commit:0:7}"  # as docker.yml tags it
  fi
}

running=$(tag_of image) running_web=$(tag_of webImage)
tag=$(next_tag "$running" crates Cargo.toml Cargo.lock Dockerfile .dockerignore examples ':!examples/external')
web=$(next_tag "$running_web" web)
previous=$(helm list -n "$namespace" --filter "^$release\$" -o json | jq -r '.[0].revision')
echo "arrakis: $running -> $tag"
echo "arrakis-web: $running_web -> $web"
echo "previous revision: $previous"

report() {
  kubectl -n "$namespace" get pods
  kubectl -n "$namespace" logs -l "app.kubernetes.io/instance=$release" --prefix --tail=15 || true
}

# A rollout that does not become ready is rolled back by Helm itself.
if ! helm upgrade "$release" deploy/helm/arrakis -n "$namespace" --reset-then-reuse-values \
  --set "image.tag=$tag" --set "webImage.tag=$web" \
  --rollback-on-failure --timeout "${TIMEOUT:-5m}" > /dev/null; then
  echo "upgrade failed; Helm went back to revision $previous"
  report
  exit 1
fi

if ! "$here/verify.py" --release "$release" --namespace "$namespace" ${VERIFY_ARGS:-}; then
  echo "the new revision does not work; rolling back to revision $previous"
  report
  helm rollback "$release" "$previous" -n "$namespace" --wait --timeout 5m
  exit 1
fi
echo "deployed ${commit:0:7}"
