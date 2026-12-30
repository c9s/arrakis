//! The exchanges arrakis has adapters for.

use arrakis_exchange_backpack::{Backpack, BackpackConfig};
use arrakis_exchange_binance::{Binance, BinanceConfig};
use arrakis_exchange_bitfinex::{Bitfinex, BitfinexConfig};
use arrakis_exchange_bitget::{Bitget, BitgetConfig};
use arrakis_exchange_bullish::{Bullish, BullishConfig};
use arrakis_exchange_bybit::{Bybit, BybitConfig};
use arrakis_exchange_coinbase::{Coinbase, CoinbaseConfig};
use arrakis_exchange_cryptocom::{CryptoCom, CryptoComConfig};
use arrakis_exchange_gate::{Gate, GateConfig};
use arrakis_exchange_htx::{Htx, HtxConfig};
use arrakis_exchange_kraken::{Kraken, KrakenConfig};
use arrakis_exchange_kucoin::{Kucoin, KucoinConfig};
use arrakis_exchange_max::{Max, MaxConfig};
use arrakis_exchange_okx::{Okx, OkxConfig};
use arrakis_exchange_whitebit::{Whitebit, WhitebitConfig};
use arrakis_types::ExchangeId;

use crate::exchange::{BoxError, ExchangeFactory, NoOptions, Session};
use crate::register_exchange;

/// A factory named `$name` that builds `$adapter`, without options.
macro_rules! exchange {
    ($name:ident, $adapter:ident, |$session:ident| $config:expr) => {
        struct $name;

        impl ExchangeFactory for $name {
            const ID: ExchangeId = ExchangeId::$adapter;
            type Adapter = $adapter;
            type Options = NoOptions;

            fn build($session: &Session<'_>, _: NoOptions) -> Result<$adapter, BoxError> {
                Ok($adapter::new($config)?)
            }
        }
    };
}

fn no_testnet(session: &Session<'_>, message: &str) -> Result<(), BoxError> {
    if session.testnet() {
        return Err(message.into());
    }
    Ok(())
}

exchange!(BackpackFactory, Backpack, |session| {
    no_testnet(session, "Backpack has no testnet")?;
    BackpackConfig::new(session.market_type(), session.credentials()?)
});
register_exchange!(BackpackFactory, trading);

exchange!(BinanceFactory, Binance, |session| BinanceConfig {
    testnet: session.testnet(),
    isolated_symbol: session.isolated_symbol().cloned(),
    ..BinanceConfig::new(session.market_type(), session.credentials()?)
});
register_exchange!(BinanceFactory, trading);

exchange!(BitfinexFactory, Bitfinex, |session| {
    no_testnet(session, "Bitfinex has no testnet")?;
    BitfinexConfig::new(session.market_type(), session.credentials()?)
});
register_exchange!(BitfinexFactory, trading);

exchange!(BitgetFactory, Bitget, |session| {
    no_testnet(session, "Bitget has no testnet")?;
    BitgetConfig::new(
        session.market_type(),
        session.credentials()?,
        session.passphrase()?,
    )
});
register_exchange!(BitgetFactory, trading);

exchange!(BullishFactory, Bullish, |session| {
    no_testnet(
        session,
        "Bullish's testnet is not supported (public market data only)",
    )?;
    BullishConfig::new(session.market_type())
});
register_exchange!(BullishFactory);

exchange!(BybitFactory, Bybit, |session| {
    let credentials = session.credentials()?;
    if session.testnet() {
        BybitConfig::testnet(session.market_type(), credentials)
    } else {
        BybitConfig::new(session.market_type(), credentials)
    }
});
register_exchange!(BybitFactory, trading);

// The user stream follows every online product (user_symbols empty).
exchange!(CoinbaseFactory, Coinbase, |session| {
    let (credentials, passphrase) = (session.credentials()?, session.passphrase()?);
    if session.testnet() {
        CoinbaseConfig::sandbox(session.market_type(), credentials, passphrase)
    } else {
        CoinbaseConfig::new(session.market_type(), credentials, passphrase)
    }
});
register_exchange!(CoinbaseFactory, trading);

exchange!(CryptoComFactory, CryptoCom, |session| {
    no_testnet(session, "Crypto.com has no testnet")?;
    CryptoComConfig::new(session.market_type())
});
register_exchange!(CryptoComFactory);

exchange!(GateFactory, Gate, |session| {
    no_testnet(
        session,
        "Gate's testnet is not supported (public market data only)",
    )?;
    GateConfig::new(session.market_type())
});
register_exchange!(GateFactory);

exchange!(HtxFactory, Htx, |session| {
    no_testnet(session, "HTX has no testnet")?;
    HtxConfig::new(session.market_type())
});
register_exchange!(HtxFactory);

exchange!(KrakenFactory, Kraken, |session| {
    no_testnet(session, "Kraken has no testnet")?;
    KrakenConfig::new(session.market_type())
});
register_exchange!(KrakenFactory);

exchange!(KucoinFactory, Kucoin, |session| {
    no_testnet(session, "KuCoin has no testnet")?;
    KucoinConfig::new(
        session.market_type(),
        session.credentials()?,
        session.passphrase()?,
    )
});
register_exchange!(KucoinFactory, trading);

exchange!(MaxFactory, Max, |session| {
    no_testnet(session, "MAX has no testnet")?;
    MaxConfig::new(session.market_type(), session.credentials()?)
});
register_exchange!(MaxFactory, trading);

// OKX calls its testnet "demo trading": same hosts, a header selects it.
exchange!(OkxFactory, Okx, |session| {
    let (credentials, passphrase) = (session.credentials()?, session.passphrase()?);
    if session.testnet() {
        OkxConfig::demo(session.market_type(), credentials, passphrase)
    } else {
        OkxConfig::new(session.market_type(), credentials, passphrase)
    }
});
register_exchange!(OkxFactory, trading);

exchange!(WhitebitFactory, Whitebit, |session| {
    no_testnet(session, "WhiteBIT has no testnet")?;
    WhitebitConfig::new(session.market_type())
});
register_exchange!(WhitebitFactory);
