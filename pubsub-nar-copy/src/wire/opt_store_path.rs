use bytes::{BufMut, BytesMut};
use nom::{IResult, Parser as _};

use crate::wire::{self, NixDeserialize, NixSerialize, ProtocolVersion, StorePath};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OptStorePath {
    StorePath(StorePath),
    Nothing,
}

impl TryFrom<String> for OptStorePath {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        TryFrom::try_from(value.as_str())
    }
}

impl TryFrom<&str> for OptStorePath {
    type Error = String;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        if value.is_empty() {
            Ok(OptStorePath::Nothing)
        } else {
            StorePath::try_from(value).map(OptStorePath::StorePath)
        }
    }
}

impl From<OptStorePath> for Option<String> {
    fn from(value: OptStorePath) -> Self {
        match value {
            OptStorePath::StorePath(store_path) => Some((&store_path).into()),
            OptStorePath::Nothing => None,
        }
    }
}

impl<'a> NixDeserialize<'a> for OptStorePath {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        String::deserialize(protocol_version).map(|string| {
            if string.is_empty() {
                OptStorePath::Nothing
            } else {
                OptStorePath::StorePath(string.as_str().try_into().unwrap())
            }
        })
    }
}

impl NixSerialize for OptStorePath {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        match self {
            OptStorePath::StorePath(store_path) => store_path.serialize(protocol_version, bytes),
            OptStorePath::Nothing => bytes.put_u64_le(0),
        }
    }
}
