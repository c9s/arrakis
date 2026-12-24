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

## Platforms Binance and Bitget block (August 2026)

Both exchanges announced controls on transactions with the same 16 platforms:
transfers to or from them may be reviewed, rejected or lead to account
restrictions. Bitget's notice ("Bitget Continues to Implement Additional Controls
on Sanctioned Entities", 2026-08-15) names no regime; the reasons below are from
the sanctions each date matches, per news coverage. Never integrate these either.

| Platform | Blocked from | Reason |
|---|---|---|
| Aban Tether Exchange | 2026-08-07 | OFAC (Iran): moving funds for the IRGC |
| Shelbit (Shelbit General Trading LLC) | 2026-08-07 | OFAC (Iran): moving funds for the IRGC |
| A7 Africa | 2026-08-13 | A7 network (Russia sanctions evasion, A7A5 ruble stablecoin); the designating authority is not named in the notices |
| A7 Nigeria | 2026-08-13 | same as A7 Africa |
| PilotFinance Ltd | 2026-08-13 | same date and wave as the A7 entities; reason not stated |
| HTX (Huobi Global SA) | 2026-08-23 | EU 21st Russia package (in force 2026-08-23); UK since 2026-05-26 |
| EXMO Ltd | 2026-08-23 | EU 21st Russia package; also UK-sanctioned before the notice |
| ABCeX (Nueva Cryptologia S.A.S DE C.V.) | 2026-08-23 | EU 21st Russia package (Russian crypto services) |
| Aifory Pro (Sooty Ltd.) | 2026-08-23 | EU 21st Russia package |
| BitPapa | 2026-08-23 | EU 21st Russia package; OFAC since 2024 |
| Exnode and Exnode Pay (Arvix) | 2026-08-23 | EU 21st Russia package |
| Monease Ltd | 2026-08-23 | EU 21st Russia package |
| NoOnecrypto INC. | 2026-08-23 | EU 21st Russia package |
| Rapira | 2026-08-23 | EU 21st Russia package |
| Tradex (Brightum LLC) | 2026-08-23 | EU 21st Russia package |
| WhiteBird | 2026-08-23 | EU 21st Russia package |

Bitget's list is read from its own notice
(<https://www.bitget.com/support/articles/12560603892077>). Binance's notice was
not read directly: news reports (CoinGape, BeInCrypto, CryptoRank) give the
same names and dates. The per-name reasons for 2026-08-23 are the wave's stated
reason, not a check of each name in the EU regulation.

## Where to check

- OFAC SDN search: <https://sanctionssearch.ofac.treas.gov/>
- EU sanctions map and consolidated list: <https://www.sanctionsmap.eu/>
- UK sanctions list (OFSI): <https://www.gov.uk/government/publications/the-uk-sanctions-list>

Secondary sources used for this review: TRM Labs (HTX UK designation, EU 19th
and 20th packages), Scorechain (EU 22nd package, KuCoin), Chainalysis (OFAC
tracker), Treasury press releases (Garantex/Grinex 2025, Iran 2026).
