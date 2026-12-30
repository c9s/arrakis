# arrakis Helm chart

Runs the arrakis services on Kubernetes, the same programs the systemd deploy
(`deploy/README.md`) runs on a host:

| component | image | does | port |
|---|---|---|---|
| `marketdata` | `ghcr.io/c9s/arrakis` | `arrakis marketdata serve`: exchanges' books, trades, klines, tickers | 50051 (gRPC, `/ws`, `/healthz`, `/stats`) |
| `pricing` | same | `arrakis pricing serve`, reads market data in-cluster | 50061 |
| `feature` | same | `arrakis feature serve`, reads market data in-cluster | 50071 |
| `recorder` | same | `arrakis feature record`: hourly gzip JSON lines of every feature topic, `keepHours` kept | none |
| `web` | `ghcr.io/c9s/arrakis-web` | the Next.js dashboards | 3000 |

Public market data only by default: no API keys, no Secrets (for exchanges
that need them, see [below](#api-keys-for-market-data)). Configs default to
`deploy/marketdata.toml`, `deploy/pricing.toml` and `deploy/features.toml`
(`files/` links to them); give your own TOML in `marketdata.config`,
`pricing.config` or `feature.config`. A config change rolls only its pod.

Images: every push to main publishes `main` and `sha-<short sha>` of both
images (`.github/workflows/docker.yml`), v* tags the release versions. The
default tag is `main` with `pullPolicy: Always`; pin `image.tag` and
`webImage.tag` to a `sha-…` for a reproducible install.

```sh
helm install arrakis deploy/helm/arrakis -n arrakis --create-namespace \
  --set image.tag=sha-1234567 --set webImage.tag=sha-1234567
kubectl -n arrakis get pods
kubectl -n arrakis port-forward svc/arrakis-marketdata 50051
arrakis marketdata stats --server http://127.0.0.1:50051
```

## The dashboards need the WebSockets in the browser

The web pages open the services' `/ws` from the browser, so the browser must
reach marketdata, pricing and feature, not only web. Either give each a
tunnel or ingress host (`cloudflared.hosts.*`, `ingress.hosts.*`; the web pod
is then told `wss://<host>/ws`), or set the URLs yourself (`web.urls.*`), e.g. over port-forwards:

```sh
helm upgrade arrakis deploy/helm/arrakis -n arrakis --reset-then-reuse-values \
  --set web.urls.marketdata=ws://127.0.0.1:50051/ws \
  --set web.urls.pricing=ws://127.0.0.1:50061/ws \
  --set web.urls.feature=ws://127.0.0.1:50071/ws
for s in marketdata:50051 pricing:50061 feature:50071 web:3000; do
  kubectl -n arrakis port-forward svc/arrakis-${s%%:*} ${s##*:} & done
open http://127.0.0.1:3000
```

## Cloudflare Tunnel

`cloudflared` (off by default) publishes the services through a Cloudflare
Tunnel: it connects out, so the cluster needs no Ingress, LoadBalancer or
open port. Use a tunnel of its own for each cluster: connectors sharing a
token share its traffic, and another deployment's routes do not resolve here.

1. In the Cloudflare dashboard create a tunnel and copy its token.
2. Put the token in a Secret (the file keeps it out of the shell history):

   ```sh
   kubectl -n arrakis create secret generic arrakis-cloudflared --from-file=token=./tunnel-token.txt
   ```

   The file must have no trailing newline.
3. Give the hostnames in a local values file (`values-*.yaml` is ignored by
   git), then switch it on:

   ```yaml
   # deploy/helm/arrakis/values-mycluster.yaml
   cloudflared:
     enabled: true
     hosts:
       web: arrakis.example.com
       marketdata: md.example.com
       pricing: pricing.example.com
       feature: feature.example.com
   ```

   ```sh
   helm upgrade arrakis deploy/helm/arrakis -n arrakis --reset-then-reuse-values \
     -f deploy/helm/arrakis/values-mycluster.yaml
   ```
4. Add the public hostnames to the tunnel, each to the Service URL
   `helm status arrakis -n arrakis` prints (type HTTP). One subdomain level
   only (`md-k8s.example.com`, not `md.k8s.example.com`), unless the zone has
   a certificate for more.

A hostname publishes the service's whole port, `/stats` included; set the
route's path to `^/ws$` to publish the WebSocket only. The Pricing Health
page reads `/stats` through those public URLs, so it needs them open.

## Several market data servers behind a gateway

`marketdata.shards` splits the feeds over servers of their own, one pod each,
and puts a gateway (`arrakis gateway serve`) in front. The gateway takes the
`arrakis-marketdata` service's name and port, so pricing, features, the web
app and tunnel routes stay as they are; a shard restarting makes only its own
books stale.

```yaml
marketdata:
  shards:
    a: [binance, binance-futures, max]
    b: [kraken, okx, bybit]
  upstreams: []   # servers elsewhere: [{ name: tokyo, url: "http://10.0.0.2:50051" }]
```

A feed in no shard is not served. A topic several servers publish comes from
the first: shards by name, then `upstreams` in order.

## API keys for market data

None of the exchanges in this repository needs a key for market data; one of
your own may (`FEED_NEEDS_KEYS`, `examples/external/README.md`). The server
reads keys from the environment only, never from the TOML. Put them in a
Secret and name it in `marketdata.envFromSecrets`:

```sh
# keys.env, outside the repository, a line per variable, values without quotes:
#   DEMO_API_KEY=...
#   DEMO_API_SECRET=...
kubectl -n arrakis-private create secret generic exchange-keys --from-env-file=keys.env
```

```yaml
image: { repository: registry.example.com/my-arrakis, tag: "1.0.0" }
marketdata:
  envFromSecrets: [exchange-keys]
```

- The names are the session's `credentials` prefix (default: the exchange's
  name in upper case) with `_API_KEY` and `_API_SECRET`. Every key of the
  Secret becomes a variable, so keep nothing else in it.
- Create the Secret first: without it the pod does not start
  (`CreateContainerConfigError`).
- Pods read it when they start. After changing it:
  `kubectl -n arrakis-private rollout restart deployment/arrakis-marketdata`
  (with shards, each `arrakis-marketdata-<shard>`).
- With shards every shard gets the variables; the gateway, pricing, features,
  the recorder and the web app never do.
- Whoever can read Secrets or create pods in the namespace can read the keys,
  the CI account of `deploy/kubernetes/deployer.yaml` included. Install it in
  a namespace of its own, with read-only API keys.

## Deployed by CI

`.github/workflows/deploy-k8s.yml` upgrades the release named `arrakis` after
every push to main whose images were published. `deploy/kubernetes/deploy.sh`
moves only the image tags whose sources changed and keeps the values set in
the cluster, so set hostnames and sizes once by hand with
`--reset-then-reuse-values -f values-….yaml`. `deploy/kubernetes/verify.py`
then checks books, pricing, features and the dashboards, and a failure goes
back to the previous revision. The account is limited to the namespace
(`deploy/kubernetes/deployer.yaml`); its server, CA and token are the
`KUBE_SERVER`, `KUBE_CA` and `KUBE_TOKEN` secrets of the `singapore`
environment.

## Values worth knowing

| value | default | |
|---|---|---|
| `image.tag`, `webImage.tag` | `main` | pin a `sha-…` |
| `marketdata.config` (and `pricing`, `feature`) | chart file | TOML text; marketdata's listen address is overridden |
| `marketdata.envFromSecrets` | `[]` | Secrets whose keys become environment variables of the market data servers, see above |
| `marketdata.shards`, `marketdata.upstreams` | `{}`, `[]` | several market data servers behind a gateway, see above |
| `recorder.persistence.enabled` | `false` | `true` keeps recordings on a PVC (`size` 10Gi: LKE's smallest volume) |
| `ingress.enabled`, `ingress.hosts.*`, `ingress.className`, `ingress.tls` | off | one host per service |
| `cloudflared.enabled`, `cloudflared.hosts.*`, `cloudflared.existingSecret` | off | Cloudflare Tunnel, see above |
| `*.resources` | requests + memory limits | no CPU limits (throttling hurts stream handling) |
| `logLevel` | `info` | `RUST_LOG` |

Pods run as uid 65532 with a read-only root filesystem and no capabilities.
Every component is a single replica: market data owns its exchange
connections, and two replicas would be two independent copies, not a
shared state.
