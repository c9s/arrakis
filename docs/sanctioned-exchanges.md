# Sanctioned exchanges

Exchanges on a US (OFAC), EU or UK sanctions list are not deployed: no session,
no market data feed, no pricing source. Check this list, then the official lists
below, **before adding or deploying an exchange**, and again when one already
deployed is in the news.

An adapter crate for a listed exchange may stay in the workspace (it is code, not
a connection), but it must not appear in `deploy/*.toml`.

Last reviewed: 2026-12-25. Sanctions change often; this file is a reminder, not
the source of truth.

## Exchanges we have adapters for

| Exchange | Sanctioned by | Since | In arrakis |
|---|---|---|---|
| HTX (Huobi Global S.A.) | UK (Russia regulations; OFSI says it covers the HTX platform), EU (21st Russia package) | UK 2026-05-26, EU 2026-07-23 | adapter `arrakis-exchange-htx` kept; removed from deployment 2026-12-25 |
| KuCoin | EU (22nd Russia package, transaction ban) | 2026-12-18 (reported; check the Official Journal) | adapter `arrakis-exchange-kucoin` kept; removed from deployment 2026-12-25 |

Neither is on the OFAC SDN list. KuCoin's 2025 US guilty plea (unlicensed money
transmission, exit from the US market) is a criminal case, not a sanction.

## Other sanctioned exchanges (never integrate)

Russia-related:

- Garantex: OFAC 2022, re-designated 2025-08; EU 16th package.
- Grinex (Garantex's successor, A7A5 stablecoin): OFAC 2025-08; EU 19th package (2025-10).
- SUEX, Chatex: OFAC 2021.
- Cryptex, PM2BTC: OFAC / FinCEN 2024-09.
- Bitpapa and other Russian P2P platforms: OFAC 2024.
- Bitzlato: FinCEN primary money laundering concern 2023.
- Since 2026-05-24 the EU bans **all** transactions with Russian and Belarusian
  crypto-asset service providers (20th package), listed by name or not; the
  22nd package added Kyrgyz platforms tied to the A7 network.

Iran-related (OFAC, 2026):

- Zedcex, Zedxion (2026-01).
- Nobitex, Wallex, Bitpin, Ramzinex.
- Shelbit Exchange, Aban Tether (2026-08).
- BitBank (Babak Zanjani, 2026-09).

Other:

- Huione Group (Cambodia): FinCEN section 311 (2025); not an SDN listing, but it
  cuts off US dollar access.

## Where to check

- OFAC SDN search: <https://sanctionssearch.ofac.treas.gov/>
- EU sanctions map and consolidated list: <https://www.sanctionsmap.eu/>
- UK sanctions list (OFSI): <https://www.gov.uk/government/publications/the-uk-sanctions-list>

Secondary sources used for this review: TRM Labs (HTX UK designation, EU 19th
and 20th packages), Scorechain (EU 22nd package, KuCoin), Chainalysis (OFAC
tracker), Treasury press releases (Garantex/Grinex 2025, Iran 2026).
