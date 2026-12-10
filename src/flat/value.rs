//! The stored form of a value: a tag byte, then the bytes of the value.
//!
//! A deletion is stored as a tombstone, a value of its own, so that every
//! change of a key leaves a row in the history (see
//! [`crate::middlewares::table_schema::VersionedKeyValueSchema::HAS_TOMBSTONES`]).
//! Any byte string is a value, the empty one included.

use std::borrow::Cow;

use crate::{
    backends::serde::{Decode, Encode},
    errors::{DecResult, DecodeError},
};

const TOMBSTONE: u8 = 0;
const VALUE: u8 = 1;

/// A value as stored: a value or a tombstone.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StoredValue(Box<[u8]>);

impl StoredValue {
    pub fn value(bytes: &[u8]) -> Self {
        let mut stored = Vec::with_capacity(1 + bytes.len());
        stored.push(VALUE);
        stored.extend_from_slice(bytes);
        Self(stored.into_boxed_slice())
    }

    pub fn tombstone() -> Self {
        Self(Box::new([TOMBSTONE]))
    }

    pub fn from_option(value: Option<&[u8]>) -> Self {
        match value {
            Some(bytes) => Self::value(bytes),
            None => Self::tombstone(),
        }
    }

    pub fn is_tombstone(&self) -> bool {
        self.0[0] == TOMBSTONE
    }

    /// The value; `None` for a tombstone.
    pub fn as_value(&self) -> Option<&[u8]> {
        (!self.is_tombstone()).then(|| &self.0[1..])
    }

    pub fn into_value(self) -> Option<Box<[u8]>> {
        self.as_value().map(Box::from)
    }
}

impl Encode for StoredValue {
    fn encode(&self) -> Cow<[u8]> {
        Cow::Borrowed(&self.0)
    }
}

impl Decode for StoredValue {
    fn decode(input: &[u8]) -> DecResult<Cow<Self>> {
        match input {
            [TOMBSTONE] | [VALUE, ..] => Ok(Cow::Owned(Self(Box::from(input)))),
            _ => Err(DecodeError::Custom("not a stored value")),
        }
    }

    fn decode_owned(input: Vec<u8>) -> DecResult<Self> {
        match input.as_slice() {
            [TOMBSTONE] | [VALUE, ..] => Ok(Self(input.into_boxed_slice())),
            _ => Err(DecodeError::Custom("not a stored value")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_round_trip() {
        for value in [None, Some(&b""[..]), Some(&[0][..]), Some(&b"abc"[..])] {
            let stored = StoredValue::from_option(value);
            assert_eq!(stored.as_value(), value);
            assert_eq!(stored.is_tombstone(), value.is_none());
            let decoded = StoredValue::decode(&stored.encode()).unwrap().into_owned();
            assert_eq!(decoded, stored);
            let decoded = StoredValue::decode_owned(stored.encode().into_owned()).unwrap();
            assert_eq!(decoded, stored);
        }
        assert!(StoredValue::decode(&[]).is_err());
        assert!(StoredValue::decode(&[TOMBSTONE, 0]).is_err());
        assert!(StoredValue::decode(&[2]).is_err());
    }
}
