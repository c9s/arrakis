//! The generated `arrakis.feature.v1` code, and features in its terms.

use arrakis_feature::{Schema, Status, Value};

/// Generated code for `arrakis.feature.v1`.
#[allow(clippy::all, missing_docs)]
pub mod v1 {
    tonic::include_proto!("arrakis.feature.v1");

    /// The encoded `FileDescriptorSet` of the schema, for gRPC server reflection.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        include_bytes!(concat!(env!("OUT_DIR"), "/descriptor.bin"));
}

use v1 as pb;

pub fn status(s: Status) -> pb::Status {
    match s {
        Status::Warming => pb::Status::Warming,
        Status::Ready => pb::Status::Ready,
        Status::Stale => pb::Status::Stale,
    }
}

/// `None` for `STATUS_UNSPECIFIED` or a number this version does not know.
pub fn from_status(s: i32) -> Option<Status> {
    match pb::Status::try_from(s).ok()? {
        pb::Status::Warming => Some(Status::Warming),
        pb::Status::Ready => Some(Status::Ready),
        pb::Status::Stale => Some(Status::Stale),
        pb::Status::Unspecified => None,
    }
}

pub fn value(v: &Value) -> pb::update::Value {
    match v {
        Value::Scalar(x) => pb::update::Value::Scalar(*x),
        Value::Record(values) => pb::update::Value::Record(pb::Record {
            values: values.to_vec(),
        }),
    }
}

pub fn from_value(v: &pb::update::Value) -> Value {
    match v {
        pb::update::Value::Scalar(x) => Value::Scalar(*x),
        pb::update::Value::Record(r) => Value::Record(r.values.clone().into()),
    }
}

/// A record's field names; none for a scalar.
pub fn fields(schema: &Schema) -> Vec<String> {
    match schema {
        Schema::Scalar => Vec::new(),
        Schema::Record(fields) => fields.to_vec(),
    }
}

/// The schema `fields` describe: a scalar when there are none.
pub fn schema(fields: &[String]) -> Schema {
    if fields.is_empty() {
        Schema::Scalar
    } else {
        Schema::record(fields.iter().cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_and_statuses_round_trip() {
        for s in [Status::Warming, Status::Ready, Status::Stale] {
            assert_eq!(from_status(status(s) as i32), Some(s));
        }
        assert_eq!(from_status(0), None);
        assert_eq!(from_status(99), None);
        let record = Value::Record(vec![1.5, f64::NAN].into());
        assert!(from_value(&value(&record)).same(&record));
        assert!(from_value(&value(&Value::Scalar(2.0))).same(&Value::Scalar(2.0)));
        let s = Schema::record(["a", "b"]);
        assert_eq!(schema(&fields(&s)), s);
        assert_eq!(schema(&fields(&Schema::Scalar)), Schema::Scalar);
    }
}
