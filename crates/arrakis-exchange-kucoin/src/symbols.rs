//! arrakis symbols (`BTCUSDT`) to KuCoin's (`BTC-USDT`). The dash cannot be
//! put back by rule, so the map is learned from the symbol list.

use std::collections::HashMap;
use std::sync::Mutex;

use arrakis_exchange::Result;
use arrakis_types::{ExchangeError, Symbol};
use reqwest::Method;

use crate::convert;
use crate::model::SymbolInfo;
use crate::rest::RestClient;

pub(crate) const SYMBOLS_PATH: &str = "/api/v2/symbols";

#[derive(Debug, Default)]
pub(crate) struct SymbolMap(Mutex<HashMap<Symbol, String>>);

impl SymbolMap {
    pub(crate) fn remember(&self, infos: &[SymbolInfo]) {
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        for info in infos {
            map.insert(convert::symbol(&info.symbol), info.symbol.clone());
        }
    }

    fn get(&self, symbol: &Symbol) -> Option<String> {
        let map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        map.get(symbol).cloned()
    }

    /// KuCoin's name for `symbol`, fetching the symbol list on a miss (a
    /// new listing). A symbol already in KuCoin's form passes through.
    pub(crate) async fn local(&self, rest: &RestClient, symbol: &Symbol) -> Result<String> {
        if symbol.as_str().contains('-') {
            return Ok(symbol.as_str().to_owned());
        }
        if let Some(local) = self.get(symbol) {
            return Ok(local);
        }
        let infos: Vec<SymbolInfo> = rest.public(Method::GET, SYMBOLS_PATH, &[]).await?;
        self.remember(&infos);
        self.get(symbol).ok_or_else(|| ExchangeError::Rejected {
            code: None,
            message: format!("KuCoin has no symbol {symbol}"),
        })
    }
}
