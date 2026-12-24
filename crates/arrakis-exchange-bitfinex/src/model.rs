//! Bitfinex wire formats. API v2 answers with positional JSON arrays
//! (`[ID, GID, CID, SYMBOL, ...]`), so each record is decoded by index from
//! a `serde_json::Value` rather than derived.

use std::str::FromStr;

use arrakis_types::ExchangeError;
use rust_decimal::Decimal;
use serde_json::Value;

type Result<T> = std::result::Result<T, ExchangeError>;

pub(crate) fn bad(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::Other(format!("unexpected Bitfinex data: {what}"))
}

fn array(v: &Value) -> Result<&[Value]> {
    v.as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| bad(format!("expected an array, got {v}")))
}

/// Field `i`, `null` when the array is shorter (Bitfinex appends fields
/// over time and older records may lack trailing ones).
fn at(row: &[Value], i: usize) -> &Value {
    row.get(i).unwrap_or(&Value::Null)
}

/// A number, read exactly: integers as integers, floats through their
/// shortest round-trip text (`8.3e-7` becomes `0.00000083`), numeric
/// strings as written.
pub(crate) fn decimal(v: &Value) -> Result<Decimal> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Decimal::from(i))
            } else if let Some(f) = n.as_f64() {
                Decimal::from_str(&f.to_string()).map_err(|e| bad(format!("{n}: {e}")))
            } else {
                Err(bad(format!("number {n}")))
            }
        }
        Value::String(s) => Decimal::from_str(s).map_err(|e| bad(format!("{s:?}: {e}"))),
        other => Err(bad(format!("expected a number, got {other}"))),
    }
}

fn opt_decimal(v: &Value) -> Result<Option<Decimal>> {
    if v.is_null() {
        Ok(None)
    } else {
        decimal(v).map(Some)
    }
}

fn int(v: &Value) -> Result<i64> {
    v.as_i64()
        .or_else(|| v.as_f64().map(|f| f as i64))
        .ok_or_else(|| bad(format!("expected an integer, got {v}")))
}

fn opt_int(v: &Value) -> Result<Option<i64>> {
    if v.is_null() {
        Ok(None)
    } else {
        int(v).map(Some)
    }
}

fn string(v: &Value) -> Result<String> {
    v.as_str()
        .map(str::to_owned)
        .ok_or_else(|| bad(format!("expected a string, got {v}")))
}

fn opt_string(v: &Value) -> Option<String> {
    v.as_str().map(str::to_owned)
}

/// An order: `[ID, GID, CID, SYMBOL, MTS_CREATE, MTS_UPDATE, AMOUNT,
/// AMOUNT_ORIG, ORDER_TYPE, TYPE_PREV, MTS_TIF, _, FLAGS, STATUS, _, _,
/// PRICE, PRICE_AVG, PRICE_TRAILING, PRICE_AUX_LIMIT, ...]`. Amounts are
/// signed: negative is a sell; `AMOUNT` is what is left to fill.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WireOrder {
    pub id: i64,
    pub cid: Option<i64>,
    pub symbol: String,
    pub created: i64,
    pub updated: i64,
    pub amount: Decimal,
    pub amount_orig: Decimal,
    pub order_type: String,
    pub flags: i64,
    pub status: String,
    pub price: Decimal,
    pub price_avg: Decimal,
    pub price_aux_limit: Decimal,
}

impl WireOrder {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            id: int(at(row, 0))?,
            cid: opt_int(at(row, 2))?,
            symbol: string(at(row, 3))?,
            created: int(at(row, 4))?,
            updated: opt_int(at(row, 5))?.unwrap_or(int(at(row, 4))?),
            amount: decimal(at(row, 6))?,
            amount_orig: decimal(at(row, 7))?,
            order_type: string(at(row, 8))?,
            flags: opt_int(at(row, 12))?.unwrap_or(0),
            status: string(at(row, 13))?,
            price: opt_decimal(at(row, 16))?.unwrap_or_default(),
            price_avg: opt_decimal(at(row, 17))?.unwrap_or_default(),
            price_aux_limit: opt_decimal(at(row, 19))?.unwrap_or_default(),
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>> {
        array(v)?.iter().map(Self::parse).collect()
    }
}

/// A fill of one of our orders: `[ID, SYMBOL, MTS, ORDER_ID, EXEC_AMOUNT,
/// EXEC_PRICE, ORDER_TYPE, ORDER_PRICE, MAKER, FEE, FEE_CURRENCY, CID]`.
/// `MAKER` is 1 or -1; `FEE` is negative when charged. The WebSocket `te`
/// message has no fee yet (`null`); the `tu` that follows does.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WireTrade {
    pub id: i64,
    pub symbol: String,
    pub time: i64,
    pub order_id: i64,
    pub exec_amount: Decimal,
    pub exec_price: Decimal,
    pub maker: bool,
    pub fee: Option<Decimal>,
    pub fee_currency: Option<String>,
    pub cid: Option<i64>,
}

impl WireTrade {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            id: int(at(row, 0))?,
            symbol: string(at(row, 1))?,
            time: int(at(row, 2))?,
            order_id: int(at(row, 3))?,
            exec_amount: decimal(at(row, 4))?,
            exec_price: decimal(at(row, 5))?,
            maker: opt_int(at(row, 8))? == Some(1),
            fee: opt_decimal(at(row, 9))?,
            fee_currency: opt_string(at(row, 10)),
            cid: opt_int(at(row, 11))?,
        })
    }
}

/// `[WALLET_TYPE, CURRENCY, BALANCE, UNSETTLED_INTEREST,
/// AVAILABLE_BALANCE, ...]`. The available balance is `null` on the
/// WebSocket until it is calculated (see the `calc` request).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WireWallet {
    pub wallet_type: String,
    pub currency: String,
    pub balance: Decimal,
    pub available: Option<Decimal>,
}

impl WireWallet {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            wallet_type: string(at(row, 0))?,
            currency: string(at(row, 1))?,
            balance: opt_decimal(at(row, 2))?.unwrap_or_default(),
            available: opt_decimal(at(row, 4))?,
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>> {
        array(v)?.iter().map(Self::parse).collect()
    }
}

/// `[MTS, OPEN, CLOSE, HIGH, LOW, VOLUME]`: note close before high.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Candle {
    pub time: i64,
    pub open: Decimal,
    pub close: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub volume: Decimal,
}

impl Candle {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            time: int(at(row, 0))?,
            open: decimal(at(row, 1))?,
            close: decimal(at(row, 2))?,
            high: decimal(at(row, 3))?,
            low: decimal(at(row, 4))?,
            volume: decimal(at(row, 5))?,
        })
    }

    pub fn parse_list(v: &Value) -> Result<Vec<Self>> {
        array(v)?.iter().map(Self::parse).collect()
    }
}

/// One pair of `conf/pub:info:pair`: `[PAIR, [_, _, _, MIN_ORDER_SIZE,
/// MAX_ORDER_SIZE, ...]]`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PairInfo {
    pub pair: String,
    pub min_order_size: Decimal,
    pub max_order_size: Decimal,
}

impl PairInfo {
    /// The whole response: `[[[PAIR, [...]], ...]]`.
    pub fn parse_response(v: &Value) -> Result<Vec<Self>> {
        let outer = array(v)?;
        let pairs = array(outer.first().ok_or_else(|| bad("empty pair config"))?)?;
        pairs
            .iter()
            .map(|entry| {
                let entry = array(entry)?;
                let info = array(at(entry, 1))?;
                Ok(Self {
                    pair: string(at(entry, 0))?,
                    min_order_size: opt_decimal(at(info, 3))?.unwrap_or_default(),
                    max_order_size: opt_decimal(at(info, 4))?.unwrap_or_default(),
                })
            })
            .collect()
    }
}

/// The answer of a write endpoint: `[MTS, TYPE, MESSAGE_ID, _, DATA, CODE,
/// STATUS, TEXT]`, `STATUS` being `SUCCESS`, `ERROR` or `FAILURE`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Notification {
    pub data: Value,
    pub code: Option<i64>,
    pub status: String,
    pub text: String,
}

impl Notification {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            data: at(row, 4).clone(),
            code: opt_int(at(row, 5))?,
            status: string(at(row, 6))?,
            text: opt_string(at(row, 7)).unwrap_or_default(),
        })
    }

    /// The error a non-`SUCCESS` notification stands for.
    pub fn into_result(self) -> Result<Self> {
        if self.status == "SUCCESS" {
            Ok(self)
        } else {
            Err(ExchangeError::Rejected {
                code: self.code,
                message: self.text,
            })
        }
    }
}

/// A public trade: `[ID, MTS, AMOUNT, PRICE]`, amount negative when the
/// taker sold.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct PublicTradeRow {
    pub id: i64,
    pub time: i64,
    pub amount: Decimal,
    pub price: Decimal,
}

impl PublicTradeRow {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            id: int(at(row, 0))?,
            time: int(at(row, 1))?,
            amount: decimal(at(row, 2))?,
            price: decimal(at(row, 3))?,
        })
    }
}

/// A trading pair's ticker: `[BID, BID_SIZE, ASK, ASK_SIZE, DAILY_CHANGE,
/// DAILY_CHANGE_RELATIVE, LAST_PRICE, VOLUME, HIGH, LOW]` (the stream adds
/// a value Bitfinex does not document; it is ignored).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct TickerRow {
    pub change: Decimal,
    pub last: Decimal,
    pub volume: Decimal,
    pub high: Decimal,
    pub low: Decimal,
}

impl TickerRow {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            change: decimal(at(row, 4))?,
            last: decimal(at(row, 6))?,
            volume: decimal(at(row, 7))?,
            high: decimal(at(row, 8))?,
            low: decimal(at(row, 9))?,
        })
    }
}

/// A price level of the book: `[PRICE, COUNT, AMOUNT]`. Positive amounts
/// are bids, negative asks; a count of zero removes the level.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct BookEntry {
    pub price: Decimal,
    pub count: i64,
    pub amount: Decimal,
}

impl BookEntry {
    pub fn parse(v: &Value) -> Result<Self> {
        let row = array(v)?;
        Ok(Self {
            price: decimal(at(row, 0))?,
            count: int(at(row, 1))?,
            amount: decimal(at(row, 2))?,
        })
    }
}

/// `["error", CODE, MESSAGE]`, Bitfinex's error body (often with HTTP 500).
pub(crate) fn error_body(body: &str) -> Option<(i64, String)> {
    let v: Value = serde_json::from_str(body).ok()?;
    let row = v.as_array()?;
    if row.first()?.as_str()? != "error" {
        return None;
    }
    Some((
        at(row, 1).as_i64().unwrap_or(0),
        at(row, 2).as_str().unwrap_or_default().to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    #[test]
    fn decimals_are_exact() {
        assert_eq!(decimal(&json!(8.3e-7)).unwrap(), dec!(0.00000083));
        assert_eq!(decimal(&json!(117120)).unwrap(), dec!(117120));
        assert_eq!(decimal(&json!("0.02")).unwrap(), dec!(0.02));
        assert_eq!(decimal(&json!(-4.8e-8)).unwrap(), dec!(-0.000000048));
        assert!(decimal(&json!(null)).is_err());
    }

    #[test]
    fn order_by_position() {
        let v: Value = serde_json::from_str(
            r#"[215557190547,null,1755894651076,"tBTCUST",1755894651279,1755894651282,0,0.00008,
            "EXCHANGE LIMIT",null,null,null,0,"EXECUTED @ 117120.0(0.00008)",null,null,117120,117120,
            0,0,null,null,null,0,0,null,null,null,"API>BFX",null,null,{"source":"api"}]"#,
        )
        .unwrap();
        let o = WireOrder::parse(&v).unwrap();
        assert_eq!(o.id, 215557190547);
        assert_eq!(o.cid, Some(1755894651076));
        assert_eq!((o.amount, o.amount_orig), (dec!(0), dec!(0.00008)));
        assert_eq!(o.order_type, "EXCHANGE LIMIT");
        assert_eq!(o.price_avg, dec!(117120));
    }

    #[test]
    fn errors_and_notifications() {
        assert_eq!(
            error_body(r#"["error",10100,"apikey: invalid"]"#),
            Some((10100, "apikey: invalid".into()))
        );
        assert_eq!(error_body(r#"[1,2]"#), None);
        let n = Notification::parse(&json!([
            1,
            "on-req",
            null,
            null,
            [[0]],
            null,
            "ERROR",
            "Invalid order: minimum size"
        ]))
        .unwrap();
        assert_eq!(
            n.into_result().unwrap_err(),
            ExchangeError::Rejected {
                code: None,
                message: "Invalid order: minimum size".into()
            }
        );
    }
}
