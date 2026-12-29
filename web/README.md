# arrakis web

Dashboards over the market data service's `/ws` (Next.js + TypeScript). The
WebSocket URL is `MARKETDATA_URL`, read on the server per request, so one build
serves any host.

```sh
npm ci
MARKETDATA_URL=ws://127.0.0.1:50051/ws npm run dev
npm run typecheck && npm test && npm run build
```

## Features

The Features page (`/features`) shows every topic of the feature service,
grouped by feature: a table of each key's fields, status and age, and a chart
of the value picked (or of that field for every key). The browser reads the
feature service's `/ws` at `FEATURE_URL` (read per request; default: port
50071 on the page's host), subscribed to every topic. History is kept in the
browser, as on the pricing pages (`src/lib/features/store.ts`).

```sh
FEATURE_URL=wss://feature.spicetick.trade/ws MARKETDATA_URL=wss://md.spicetick.trade/ws npm run dev
```

## Compare

The Compare page (`/compare`) shows one coin on several venues side by side:
a summary, large trades, then each venue's order book and trades. Each venue
has a quote of its own, picked above its book (MAX in TWD next to Kraken in
USDC); a venue without that quote for a coin falls back to USDT, USDC, USD,
TWD, in that order. The choices are in the URL (`?coin=BTC&quotes=max:spot:TWD`,
`venues=`, `prices=USDT`), so a view can be shared.

- `rates.ts` (pure but for its hook, tested): USDT per unit of each quote, the
  mid of a live book (MAX USDT/TWD, Coinbase USDT/USD, Binance USDC/USDT;
  Bitfinex and Bybit in reserve). Dollars are not taken as equal, so a
  stablecoin's premium does not show up as a price difference. A book out of
  sync means no rate: nothing is converted or ranked by an old one.
- "Prices: As traded" leaves prices in their own quotes and still ranks the
  venues (best bid and ask, mid against the average) in USDT; "In USDT / USD /
  TWD" converts every price and amount on the page.
- The dollar floors (large trades, marked and dimmed levels) hold in TWD too,
  at the rate.

## Liquidity

The Liquidity page (`/liquidity`) draws one market's order book over time,
with its trades, in one of two views. `recorder.ts` records for both while
the page is open, whichever is shown, so changing views keeps the history.
The service keeps no book history: it starts when the market is opened.
Nothing is interpolated: a stale book or a lost connection leaves empty
columns, and prices past the last published level (OKX sends 400 levels,
about ±30 bps of BTC) are marked as no data, not as no orders.

**Heatmap** (`?view=heatmap`): time by absolute price, so an order that stays put is
a level line; brightness is the amount resting there. Trades are circles
(area: amount; those that would overlap are joined), and beside it the
amounts traded at each price over the time on screen, the largest marked POC
(point of control). Drag to move, scroll to zoom the price, Shift + scroll
the time, Live to follow the market again.

- `heatmap.ts` (pure, tested) keeps an hour of one-second columns of 1,024
  price bins, each column from a price of its own around its mid, averaging
  the second's four samples: a quarter-second order is a quarter as bright.
  A bin is a round multiple of the market's tick, at least 0.2 bps.
- The brightest color is the 99th percentile of the amounts on screen, not
  the maximum, which one huge order would set.
- `heat.gl.ts` is plain WebGL 2: the hour sits in a ring texture (15 MB) that
  the fragment shader looks up, so moving and zooming change uniforms only.
  Zoomed out, a pixel shows the average over its seconds and the largest of
  its prices. Binance futures with a full hour on screen, 1440×900 at 2× on
  Apple Silicon: 60 fps, 7% of the main thread, no long tasks.

**3D** (default; three.js, not loaded for the heatmap): time runs right (now) to
left, price is the distance from the mid at that moment, asks behind, bids in
front, bar height the amount (price × size) in that price bin. The lane
between them shows the trades that arrived in the same column, taker buys and
sells, on a height scale of their own. "Bars: Cumulative"
(`?bars=cumulative`) makes a bar the total of all orders from the mid out to
its price instead: what a market order would take to move the price that far.
The price axis also shows the best ask and bid, the mid and the prices at both
ends of the range around it, as of the newest column (a phone shows only the
mid and the ends); older columns were measured from their own mids.

- `liquidity.ts` (pure, tested) samples the book every 250 ms into 0.25 bps
  bins, ±100 bps, for 5 minutes. Range and time buttons regroup that record,
  so changing them keeps the history. A wider column shows its last sample
  and the sum of its trades.
- `scene.ts` draws every bar in two instanced draw calls; the vertex shader
  reads heights from a ring texture. Binance futures (~17,000 levels) at
  1440×900 on Apple Silicon: 60 fps, 5% of the main thread, no long tasks.

## Trade flow

The Trade flow page (`/flow`) shows one coin's trades on every exchange at
once: a lane per venue and product (its USDT, USDC, USD and FDUSD markets
together, counted as dollars without conversion), ordered by 24h volume when
the page opens. A trade enters at the right edge, taker buys above the lane's
middle and sells below; area and distance from the middle are its dollars.
Above the lanes, on the same time axis: the coin's index price (from the
pricing service) and what all lanes bought less what they sold each second,
dimmed where some lane's trades are not known.

- `flow.ts` (pure, tested) joins a market's fills of one millisecond and side
  into one dot, since an order that takes several resting orders is reported
  as as many trades. Dots sit at the exchange's own trade time, not at
  arrival: from Europe and the US trades reach the Tokyo host ~0.1 s later
  than the others. "Now" is 350 ms behind the median venue's delay, which also
  corrects a wrong clock on the viewer's computer. Exchange clocks differ, so
  leads under 0.1 s mean nothing.
- The snapshot's 200 trades start each lane with some history (seconds on
  Binance, the full five minutes on quiet venues) and close the hole of a
  short disconnect; what they do not reach is hatched, not left blank. A
  venue's own drop between it and the service is not visible here.
- Large (labelled, ringed) is the top 1% on screen, never under $10k.
- `flow.gl.ts` keeps up to 131,072 dots in a ring buffer; the vertex shader
  places them, so moving changes one uniform and only new trades are sent.
  BTC with five minutes on screen, 1440×900 at 2× on Apple Silicon: 60 fps, 9%
  of the main thread, no long tasks.

The page opens in 3D; `?view=2d` is the view above, without three.js. 3D draws the same
record as a skyline, for seeing how much hit at once and how far it spread,
where the dots of 2D overlap: a lane per venue, the largest at the back, bars
as tall as the dollars bought and sold in each 1/120 of the time shown, and
the index price on the wall behind. Exact figures and who was first are read
better in 2D. Both views share the record and the moment on screen
(`Playhead`), so changing views, paused or not, keeps both.

- `skyline.ts` (pure, tested) adds the store's dots up into a ring of columns,
  afresh ten times a second, since dots grow and arrive late.
- `skyline.scene.ts` draws the bars in one instanced call whose shader reads
  heights from a ring texture, as the Liquidity wave does. Heights are square
  roots by default; Linear is in proportion. The camera cannot go behind the
  wall. BTC, five minutes, as above: 60 fps, 6% of the main thread.

```sh
PRICING_URL=wss://pricing.spicetick.trade/ws MARKETDATA_URL=wss://md.spicetick.trade/ws npm run dev
```

## Pricing

The Pricing pages (`/pricing`) read the pricing service's `/ws`, at
`PRICING_URL` (also read per request; default: port 50061 on the page's
host). One connection serves every pricing page (`app/pricing/layout.tsx`)
and holds every index for as long as they are open, so the charts, which
draw from history kept in the browser (one point a second, up to an hour;
the service sends only the latest value), carry across pages.

Six pages, one question each (all built). The asset in view is
kept in the URL (`?asset=`) and carried across pages.

| page | question |
|---|---|
| Index | What is each asset worth now, and can the price be trusted? (cards; venue × index deviation matrix; per index: index and median, each source vs the index in bps, weights, sources with their books' spread, liquidity and age) |
| Execution | Where to trade N USD, and at what cost? (the best venue first; each venue's cost vs the index split into venue, half spread, book impact and fee, from full order books swept client-side; cost by order size on a log scale, ending where a book runs out; cumulative depth within 1% stacked by venue) |
| Derivatives | How far are contracts from spot? (a card per perpetual: mark, premium now, averaged basis, premium sparkline; the selected one's mark as the median of its three candidates on one price line, its contract book, prices and premium vs basis over time) |
| Spreads | Do cross-venue spreads pay after fees? (the best pair now, net and before fees; a buy-row × sell-column matrix of net bps at the top of book or over the depth notional, fees on or off; a pair and its reverse over time, recorded in the page, with the share of time it paid) |
| FX | Are the conversion rates and stablecoin pegs steady? (the rates the service converts with: USDC→USDT from the Binance book, USDT→TWD from MAX's, and the USD = USDC peg checked against USD/USDT pairs on one venue; USDT/TWD and USDC vs par over time; USDC/USDT by venue; how each currency reaches USDT and TWD) |
| Health | Can the prices shown be trusted right now? (a verdict and each index's state; per source, whether it was counted in its index over 5 min, 15 min or 1 h since the visit started; every source with its state, distance from the index, weight, book age, updates a second and resyncs from the market data service, the ones to look at first; the pricing and market data services' `/stats`, read through the web server's `/api/stats/<service>` since they send no CORS headers; this browser's connection) |

Developing against production prices, read-only, through an SSH tunnel:

```sh
ssh -N -L 50061:127.0.0.1:50061 root@HOST &
PRICING_URL=ws://127.0.0.1:50061/ws MARKETDATA_URL=wss://md.spicetick.trade/ws npm run dev
```

Venue colors are fixed per exchange (`dashboards/pricing/pricing.ts`, checked
for color-blind separation on the panel surface); a source quoted in another
currency than its index is drawn dashed.

## Performance

Target: `/markets` and `/compare` at 1440×900 with the refresh setting at
100 ms keep the main thread's long tasks under **50 ms in total in every
second**, and drop no data on screen.

`npm run perf` (`scripts/perf.mjs`) measures it in headless Chromium driven by
Playwright, against a running build:

```sh
npx playwright-core install chromium-headless-shell   # once
npm run build
PORT=3100 MARKETDATA_URL=wss://md.spicetick.trade/ws npm start &
npm run perf -- --base http://localhost:3100            # --cpu 4 for a slower machine
```

For each page it opens a 1440×900 window with the refresh at 100 ms
(`--refresh`), waits for the topics and 15 s of warmup (snapshots, kline
history, first paint), then measures 60 s (`--seconds`):

- **Long tasks**: a `PerformanceObserver` for `longtask` entries (main-thread
  tasks over 50 ms). Their time is summed per wall-clock second (a task over a
  second boundary is split); the worst second must stay under `--budget`
  (50 ms). Also printed: all main-thread work per second (CDP `TaskDuration`),
  long or not, to show the headroom.
- **Dropped data**: the client's own counters over the run must not move:
  `gaps` (a `seq` jump it saw and resubscribed for), `resyncs` (a snapshot the
  server sent because the page read too slowly) and closed connections.
- **Screen lag**: each order book and trades panel renders the version of its
  topic as `data-version`. The probe records when every update arrives; every
  50 ms it ages the oldest update a panel does not show yet. The newest data
  must be on screen within the refresh interval + 100 ms (200 ms), so the
  throttle never holds the last update of a burst back.

It exits 1 when a page misses any of these, or on an uncaught page error.
`--json` prints the results as JSON. The client is on `window.__arrakis` for
the probe (and the console).

Results (Apple Silicon, production feed, 2026-12-23, 100–300 updates/s per
page; each 60 s unless noted):

| page | CPU | long tasks, worst second | main thread busy | gaps / resyncs / disconnects | screen lag max |
|---|---|---|---|---|---|
| /markets | ×1 | 0 ms | 108 ms/s | 0 / 0 / 0 | 94 ms |
| /compare | ×1 | 0 ms | 149 ms/s | 0 / 0 / 0 | 101 ms |
| /markets | ×4 | 0 ms | 63 ms/s | 0 / 0 / 0 | 95 ms |
| /compare | ×4 | 0 ms | 61 ms/s | 0 / 0 / 0 | 95 ms |
| /markets | ×10 (20 s) | 0 ms | 147 ms/s | 0 / 0 / 0 | 92 ms |
| /compare | ×10 (20 s) | 0 ms | 193 ms/s | 0 / 0 / 0 | 94 ms |

At ×20 `/markets` misses the budget (182 ms in its worst second, after a
reconnect re-sent every snapshot). Before the fix in `throttle.ts` (timers
called unbound) the trailing render after a burst threw "Illegal invocation"
in the browser and never happened, and the throw kept the remaining listeners
of that frame from hearing about the update: the screen stayed on older data
until the next update.
