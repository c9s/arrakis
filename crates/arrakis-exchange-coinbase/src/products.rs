//! arrakis symbols (`BTCUSD`) to Coinbase product ids (`BTC-USD`). The dash
//! cannot be put back by rule, so the map is learned from `GET /products`.

use std::collections::HashMap;
use std::sync::Mutex;

use arrakis_exchange::Result;
use arrakis_types::{ExchangeError, Symbol};

use crate::convert;
use crate::model::Product;
use crate::rest::RestClient;

pub(crate) const PRODUCTS_PATH: &str = "/products";

#[derive(Debug, Default)]
pub(crate) struct ProductMap(Mutex<HashMap<Symbol, String>>);

impl ProductMap {
    pub(crate) fn remember(&self, products: &[Product]) {
        let mut map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        for product in products {
            map.insert(convert::symbol(&product.id), product.id.clone());
        }
    }

    fn get(&self, symbol: &Symbol) -> Option<String> {
        let map = self.0.lock().unwrap_or_else(|p| p.into_inner());
        map.get(symbol).cloned()
    }

    pub(crate) async fn fetch(&self, rest: &RestClient) -> Result<Vec<Product>> {
        let products: Vec<Product> = rest.public(PRODUCTS_PATH, &[]).await?;
        self.remember(&products);
        Ok(products)
    }

    /// The product id for `symbol`, fetching the product list on a miss (a
    /// new listing). A symbol already in Coinbase's form passes through.
    pub(crate) async fn product_id(&self, rest: &RestClient, symbol: &Symbol) -> Result<String> {
        if symbol.as_str().contains('-') {
            return Ok(symbol.as_str().to_owned());
        }
        if let Some(id) = self.get(symbol) {
            return Ok(id);
        }
        self.fetch(rest).await?;
        self.get(symbol).ok_or_else(|| ExchangeError::Rejected {
            code: None,
            message: format!("Coinbase has no product {symbol}"),
        })
    }
}
