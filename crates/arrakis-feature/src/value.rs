//! What a feature outputs: a value of a fixed shape, its status and when it
//! was computed.

use std::sync::Arc;

use arrakis_types::Timestamp;
use serde::ser::{SerializeMap, SerializeStruct};
use serde::{Deserialize, Serialize};

/// The shape of a feature's values, fixed when the feature is built, so the
/// plan can check what reads it (`of = "microprice.imbalance"`) and a
/// consumer can lay values out as columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Schema {
    Scalar,
    /// Named numbers, always the same fields in the same order.
    Record(Arc<[String]>),
}

impl Schema {
    pub fn record<I, S>(fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Record(fields.into_iter().map(Into::into).collect())
    }

    /// Where `field` is in a record; `None` for a scalar or an unknown field.
    pub fn field(&self, field: &str) -> Option<usize> {
        match self {
            Self::Scalar => None,
            Self::Record(fields) => fields.iter().position(|f| f == field),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Scalar => 1,
            Self::Record(fields) => fields.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// One value, shaped by its feature's [`Schema`]. A number that cannot be
/// computed (a venue without a book in a cross-venue record) is NaN, sent
/// as `null`.
#[derive(Debug, Clone)]
pub enum Value {
    Scalar(f64),
    /// In the order of the schema's fields.
    Record(Box<[f64]>),
}

impl Value {
    /// The number a reader takes: the scalar, or one field of a record.
    pub fn number(&self, field: Option<usize>) -> Option<f64> {
        let x = match (self, field) {
            (Self::Scalar(x), None) => *x,
            (Self::Record(values), Some(i)) => *values.get(i)?,
            _ => return None,
        };
        x.is_finite().then_some(x)
    }

    /// Equal to the bit, so NaN equals NaN and an unchanged value is not
    /// published again.
    pub fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Scalar(a), Self::Scalar(b)) => a.to_bits() == b.to_bits(),
            (Self::Record(a), Self::Record(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b.iter())
                        .all(|(x, y)| x.to_bits() == y.to_bits())
            }
            _ => false,
        }
    }
}

/// Whether a value can be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Not enough input yet (history, a window, a first book).
    Warming,
    Ready,
    /// Its input was lost (a book out of sync, too few venues, the feed
    /// down): the last value, if any, is out of date.
    Stale,
}

/// What a node computed.
#[derive(Debug, Clone)]
pub struct Output {
    pub status: Status,
    pub value: Option<Value>,
}

impl Output {
    pub fn ready(value: Value) -> Self {
        Self {
            status: Status::Ready,
            value: Some(value),
        }
    }

    pub fn warming() -> Self {
        Self {
            status: Status::Warming,
            value: None,
        }
    }

    pub fn stale() -> Self {
        Self {
            status: Status::Stale,
            value: None,
        }
    }

    pub(crate) fn same(&self, other: &Self) -> bool {
        self.status == other.status
            && match (&self.value, &other.value) {
                (Some(a), Some(b)) => a.same(b),
                (None, None) => true,
                _ => false,
            }
    }
}

/// One feature's new output, published under `topic`
/// (`feature:<name>:<key>`). As JSON: `{"topic", "at", "status", "value"}`,
/// the value a number, an object of the record's fields, or `null`.
#[derive(Debug, Clone)]
pub struct FeatureUpdate {
    pub topic: Arc<str>,
    /// When it was computed, from the time the engine was given.
    pub at: Timestamp,
    pub status: Status,
    pub value: Option<Value>,
    pub schema: Schema,
}

impl FeatureUpdate {
    /// The number a reader takes (see [`Value::number`]), by field name for
    /// a record.
    pub fn number(&self, field: Option<&str>) -> Option<f64> {
        let index = match field {
            Some(f) => Some(self.schema.field(f)?),
            None => None,
        };
        self.value.as_ref()?.number(index)
    }
}

struct Number(f64);

impl Serialize for Number {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_finite() {
            s.serialize_f64(self.0)
        } else {
            s.serialize_none()
        }
    }
}

struct Shaped<'a>(&'a Value, &'a Schema);

impl Serialize for Shaped<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match (self.0, self.1) {
            (Value::Scalar(x), _) => Number(*x).serialize(s),
            (Value::Record(values), Schema::Record(fields)) => {
                let mut map = s.serialize_map(Some(fields.len()))?;
                for (field, x) in fields.iter().zip(values.iter()) {
                    map.serialize_entry(field, &Number(*x))?;
                }
                map.end()
            }
            (Value::Record(values), Schema::Scalar) => {
                s.collect_seq(values.iter().map(|x| Number(*x)))
            }
        }
    }
}

impl Serialize for FeatureUpdate {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("FeatureUpdate", 4)?;
        st.serialize_field("topic", &*self.topic)?;
        st.serialize_field("at", &self.at.as_millis())?;
        st.serialize_field("status", &self.status)?;
        st.serialize_field(
            "value",
            &self.value.as_ref().map(|v| Shaped(v, &self.schema)),
        )?;
        st.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_serialize_by_field_and_nan_as_null() {
        let update = FeatureUpdate {
            topic: "feature:m:binance:spot:BTCUSDT".into(),
            at: Timestamp::from_millis(5),
            status: Status::Ready,
            value: Some(Value::Record(vec![1.5, f64::NAN].into())),
            schema: Schema::record(["mid", "imbalance"]),
        };
        assert_eq!(
            serde_json::to_string(&update).unwrap(),
            r#"{"topic":"feature:m:binance:spot:BTCUSDT","at":5,"status":"ready","value":{"mid":1.5,"imbalance":null}}"#
        );
        assert_eq!(update.number(Some("mid")), Some(1.5));
        assert_eq!(update.number(Some("imbalance")), None);
        assert_eq!(update.number(Some("nope")), None);
    }

    #[test]
    fn nan_equals_nan_for_change_detection() {
        assert!(Value::Scalar(f64::NAN).same(&Value::Scalar(f64::NAN)));
        assert!(!Value::Scalar(1.0).same(&Value::Scalar(2.0)));
    }
}
