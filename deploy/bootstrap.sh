#!/usr/bin/env bash
# One-time (and idempotent) host setup, run as root from this directory:
#
#   scp -r deploy root@HOST:/tmp/arrakis-deploy
#   ssh root@HOST 'cd /tmp/arrakis-deploy && ./bootstrap.sh'
#
# Re-run it whenever a file under deploy/systemd changes; releases never
# touch systemd units (the deploy user has no root rights).
set -euo pipefail
cd "$(dirname "$0")"

# Runtime user: no shell, no home. Reads releases through the deploy group.
id arrakis >/dev/null 2>&1 || useradd --system --user-group --no-create-home \
  --home-dir /nonexistent --shell /usr/sbin/nologin arrakis

# Node.js for the web dashboards (Ubuntu's package; Next.js needs >= 20.9).
command -v node >/dev/null || { apt-get update -qq && apt-get install -y -qq nodejs >/dev/null; }

install -d -o deploy -g deploy -m 750 /opt/arrakis /opt/arrakis/incoming
for name in marketdata pricing feature web; do
  install -d -o deploy -g deploy -m 750 "/opt/arrakis/$name" "/opt/arrakis/$name/releases"
  [ -e "/opt/arrakis/$name/restart" ] || install -o deploy -g deploy -m 640 /dev/null "/opt/arrakis/$name/restart"
done
[ -e /opt/arrakis/feature/reload ] || install -o deploy -g deploy -m 640 /dev/null /opt/arrakis/feature/reload
install -m 755 release.sh /opt/arrakis/release.sh

install -m 644 systemd/arrakis-marketdata.service systemd/arrakis-pricing.service \
  systemd/arrakis-feature.service systemd/arrakis-feature-recorder.service systemd/arrakis-web.service \
  systemd/arrakis-restart@.path systemd/arrakis-restart@.service \
  systemd/arrakis-reload@.path systemd/arrakis-reload@.service /etc/systemd/system/
systemctl daemon-reload
# Services start at boot; the first release starts them (via the path units).
systemctl enable arrakis-marketdata.service arrakis-pricing.service arrakis-feature.service \
  arrakis-feature-recorder.service arrakis-web.service
systemctl enable --now arrakis-restart@marketdata.path arrakis-restart@pricing.path \
  arrakis-restart@feature.path arrakis-restart@web.path arrakis-reload@feature.path

node --version
systemctl is-active arrakis-restart@marketdata.path arrakis-restart@pricing.path \
  arrakis-restart@feature.path arrakis-restart@web.path arrakis-reload@feature.path
