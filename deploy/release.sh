#!/usr/bin/env bash
# Activate a release on the host; runs as the deploy user (no root needed).
#
#   release.sh <marketdata|pricing|feature|web> <version> <tarball>
#
# Unpacks the tarball to /opt/arrakis/<name>/releases/<version>, points
# /opt/arrakis/<name>/current at it and asks systemd for a restart by writing
# /opt/arrakis/<name>/restart (arrakis-restart@<name>.path). Then waits for a
# new process to answer its health check; if none does, points current back
# at the previous release and restarts that. Keeps the newest 5 releases.
#
# When the feature service's binary did not change (a release of
# features.toml alone), it is reloaded instead of restarted
# (/opt/arrakis/feature/reload, arrakis-reload@feature.path): SIGHUP, so
# unchanged features keep their state; healthy when it is still the same
# running process 10 s later. A restart of it restarts its recorder too
# (arrakis-feature-recorder.service, PartOf).
set -euo pipefail

name=${1:?usage: release.sh <marketdata|pricing|feature|web> <version> <tarball>}
version=${2:?version}
tarball=${3:?tarball}

case $name in
  marketdata) health=http://127.0.0.1:50051/healthz ;;
  pricing)    health=http://127.0.0.1:50061/healthz ;;
  feature)    health=http://127.0.0.1:50071/healthz ;;
  web)        health=http://127.0.0.1:3000/ ;;
  *) echo "unknown component: $name" >&2; exit 2 ;;
esac
[[ $version =~ ^[A-Za-z0-9._-]+$ ]] || { echo "bad version: $version" >&2; exit 2; }

base=/opt/arrakis/$name
unit=arrakis-$name.service
keep=5
mkdir -p "$base/releases"
cd "$base"

log() { echo "[$name] $*"; }

unpack() {
  local tmp
  tmp=$(mktemp -d "$base/releases/.incoming.XXXXXX")
  tar -xzf "$tarball" -C "$tmp"
  chmod -R u=rwX,g=rX,o= "$tmp"
  chmod 750 "$tmp"
  rm -rf "releases/$version"
  mv "$tmp" "releases/$version"
}

point_at() {
  ln -sfn "releases/$1" current.new
  mv -T current.new current
}

invocation() { systemctl show -p InvocationID --value "$unit"; }

# After a reload: still the same running process after 10 s.
stays_up() {
  local id=$1
  sleep 10
  if [[ $(systemctl is-active "$unit") == active && $(invocation) == "$id" ]]; then
    log "running after 10s"
    return 0
  fi
  log "$unit did not stay up"
  return 1
}

# Ask for a reload (same process, config read again) and check it stays up.
reload_and_check() {
  local before
  before=$(invocation)
  if [[ -z $before || $(systemctl is-active "$unit") != active ]]; then
    log "$unit is not running; restarting instead"
    return 2
  fi
  date +%s.%N > reload
  log "reload asked"
  stays_up "$before"
}

# Ask for a restart and wait until a new process passes the health check.
restart_and_check() {
  local before after i
  before=$(invocation)
  date +%s.%N > restart
  for i in $(seq 1 30); do
    after=$(invocation)
    [[ -n $after && $after != "$before" ]] && break
    sleep 1
  done
  if [[ -z $after || $after == "$before" ]]; then
    log "systemd did not restart $unit"
    return 1
  fi
  if [[ -z $health ]]; then
    stays_up "$after"
    return
  fi
  for i in $(seq 1 90); do
    if curl -fsS -o /dev/null --max-time 2 "$health"; then
      log "healthy after ${i}s ($health)"
      return 0
    fi
    sleep 1
  done
  log "no healthy answer from $health"
  return 1
}

previous=$(readlink current 2>/dev/null | sed 's|^releases/||' || true)
log "unpacking $version (previous: ${previous:-none})"
unpack
point_at "$version"

activate() {
  if [[ $name == feature && -n $previous && $previous != "$version" ]] &&
     cmp -s "releases/$previous/arrakis" "releases/$version/arrakis"; then
    log "same binary as $previous: reloading"
    local status=0
    reload_and_check || status=$?
    [[ $status -ne 2 ]] && return $status
  fi
  restart_and_check
}

if ! activate; then
  journalctl -u "$unit" -n 30 --no-pager 2>/dev/null || true
  if [[ -n $previous && $previous != "$version" && -d releases/$previous ]]; then
    log "rolling back to $previous"
    point_at "$previous"
    restart_and_check || log "rollback did not come up healthy either"
  fi
  exit 1
fi

# Prune: keep the newest $keep, never the one now live.
ls -1t releases | grep -v '^\.' | tail -n +$((keep + 1)) | while read -r old; do
  [[ $old == "$version" ]] && continue
  rm -rf "releases/$old"
  log "pruned $old"
done
rm -f "$tarball"
log "live: $version"
