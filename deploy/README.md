# Deploying to a host (binaries + systemd)

(For Kubernetes, see the Helm chart in [`helm/arrakis`](helm/arrakis/README.md):
the same services from the `ghcr.io/c9s/arrakis` and `ghcr.io/c9s/arrakis-web`
images.)

The market data service, the pricing service, the feature service and its recorder, and the web dashboards run as
plain programs under systemd: no containers. Everything listens on loopback; put a reverse proxy
or a tunnel (e.g. a host-installed `cloudflared`) in front.

| unit | program | listens on |
|---|---|---|
| `arrakis-marketdata.service` | `arrakis marketdata serve -c marketdata.toml` | `127.0.0.1:50051` (gRPC, `/ws`, `/healthz`, `/stats`) |
| `arrakis-pricing.service` | `arrakis pricing serve pricing.toml` (same binary, reads market data from `:50051`) | `127.0.0.1:50061` (gRPC `arrakis.pricing.v1`, `/ws`, `/healthz`, `/stats`) |
| `arrakis-feature.service` | `arrakis feature serve features.toml` (same binary, reads market data from `:50051`) | `127.0.0.1:50071` (gRPC `arrakis.feature.v1`, `/ws`, `/healthz`, `/stats`) |
| `arrakis-feature-recorder.service` | `arrakis feature record` (same release, subscribes to every topic of `:50071`), to `/var/lib/arrakis-feature/features-<UTC hour>.jsonl.gz` (72 h kept); restarted with the feature service (`PartOf`) | nothing |
| `arrakis-web.service` | Next.js standalone server on Node.js | `127.0.0.1:3000` |

All run as the `arrakis` system user (no shell, no home) with systemd's
sandboxing on, and read their release through the `deploy` group.

## Layout on the host

```
/opt/arrakis/
  incoming/                     uploads from CI (tarballs, release.sh)
  marketdata/
    releases/<version>/         arrakis, marketdata.toml, pricing.toml, REVISION
    current -> releases/<version>
    restart                     written by release.sh to ask for a restart
  pricing/                      the same tarball as marketdata, released after it
    releases/<version>/
    current -> releases/<version>
    restart
  feature/                      the same tarball again (features.toml)
    releases/<version>/
    current -> releases/<version>
    restart
    reload                      written by release.sh when only features.toml changed
  web/
    releases/<version>/         server.js, .next/, node_modules/, REVISION
    current -> releases/<version>
    restart
```

## How a release goes live

`.github/workflows/deploy.yml` builds on every push to main that touches
them, then (if the deploy secrets are set) uploads the tarballs and runs
`release.sh <name> <version> <tarball>` over SSH as the `deploy` user, for
each component the push changed: market data for crates other than
`arrakis-pricing*`, `Cargo.*`, `marketdata.toml`; pricing for crates, `Cargo.*`,
`pricing.toml`; feature for crates other than `arrakis-pricing*`, `Cargo.*`,
`features.toml`; web for `web/`; all of them for `release.sh` or a manual run
(`workflow_dispatch`). So a web, pricing or feature change never restarts market data.

1. unpack to `releases/<version>` and point `current` at it;
2. write `restart`: `arrakis-restart@<name>.path` sees it and restarts the
   unit, so the deploy user needs no root rights;
   For the feature service, when the binary is the same as the previous
   release's (only `features.toml` changed), `reload` is written instead:
   `arrakis-reload@feature.path` reloads the unit (SIGHUP), so unchanged
   features keep their state (the recorder takes new topics as they come; a
   restart of the feature service restarts it too);
3. wait for the new process to answer its health check (after a reload: still
   the same running process 10 s later); if it does not,
   point `current` back at the previous release and restart that;
4. keep the newest 5 releases.

Roll back by hand the same way:

```sh
cd /opt/arrakis/marketdata && ln -sfn releases/<older> current && date > restart
```

## Setting up a host

Needs a `deploy` user that CI logs in as (SSH key only). Then, as root:

```sh
scp -r deploy root@HOST:/tmp/arrakis-deploy
ssh root@HOST 'cd /tmp/arrakis-deploy && ./bootstrap.sh'
```

`bootstrap.sh` creates the `arrakis` user, installs Node.js (Ubuntu's
package), the directories and the units. Re-run it after changing anything
under `systemd/`; releases never touch units.

Web server environment: set `MARKETDATA_URL` (the WebSocket URL browsers
connect to, e.g. `wss://md.example.com/ws`) in a drop-in, read per request:

```sh
systemctl edit arrakis-web     # [Service]
                               # Environment=MARKETDATA_URL=wss://md.example.com/ws
```

Likewise `PRICING_URL` (pricing pages) and `FEATURE_URL` (Features page):
browsers connect to them directly, so each service needs a tunnel hostname
(deployed: `md.`, `pricing.` and `feature.spicetick.trade`, to ports 50051,
50061 and 50071).

## GitHub settings

Secrets: `DEPLOY_HOST`, `DEPLOY_USER`, `DEPLOY_SSH_KEY` (private key),
`DEPLOY_KNOWN_HOSTS` (`ssh-keyscan -t ed25519 HOST`). Without them the
workflow only builds; the artifacts stay downloadable for 14 days.

## Operating

```sh
systemctl status arrakis-marketdata arrakis-pricing arrakis-web
journalctl -u arrakis-marketdata -f
cat /opt/arrakis/marketdata/current/REVISION
curl -s 127.0.0.1:50051/healthz
/opt/arrakis/marketdata/current/arrakis marketdata stats   # reconnects, book resyncs, idle topics
curl -s 127.0.0.1:50061/stats                              # pricing: feed connects/disconnects, updates per topic
```
