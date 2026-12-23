use bytes::{BufMut, BytesMut};
use nom::{IResult, Parser as _};

use crate::wire::{self, Error, NixDeserialize, NixSerialize, ProtocolVersion, StorePath};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OptStorePath {
    StorePath(StorePath),
    Nothing,
}

impl TryFrom<String> for OptStorePath {
    type Error = Error<Vec<u8>>;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        TryFrom::try_from(value.as_str()).map_err(|err: Error<&[u8]>| err.cloned())
    }
}

impl<'a> TryFrom<&'a str> for OptStorePath {
    type Error = Error<&'a [u8]>;

    fn try_from(value: &'a str) -> Result<Self, Self::Error> {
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
    fn deserialize(
        protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        move |input| {
            let (input_without_store_path, size) = nom::number::le_u64().parse(input)?;
            if size == 0 {
                Ok((input_without_store_path, OptStorePath::Nothing))
            } else {
                let (input, store_path) = StorePath::deserialize(protocol_version).parse(input)?;
                Ok((input, OptStorePath::StorePath(store_path)))
            }
        }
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
