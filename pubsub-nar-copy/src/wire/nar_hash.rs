use std::io::{Cursor, Write as _};

use base64::Engine;
use bytes::{BufMut as _, BytesMut};
use nom::{Finish as _, IResult, Parser as _};

use crate::wire::{self, Error, NixDeserialize, NixSerialize, ProtocolVersion};

#[derive(PartialEq, Copy, Clone, Debug, Eq)]
pub struct NarHash([u8; 32]);

impl<'a> TryFrom<&'a str> for NarHash {
    type Error = Error<&'a [u8]>;

    fn try_from(value: &'a str) -> Result<Self, Self::Error> {
        nom::combinator::complete(deserialize_from_string())
            .parse(value.as_bytes())
            .finish()
            .map(|(_, res)| res)
    }
}

impl TryFrom<String> for NarHash {
    type Error = Error<Vec<u8>>;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        NarHash::try_from(value.as_str()).map_err(|err| err.cloned())
    }
}

impl NarHash {
    pub fn to_sri(&self) -> String {
        let mut enc =
            base64::write::EncoderStringWriter::new(&base64::engine::general_purpose::STANDARD);
        enc.write_all(&self.0).expect("write to String to succeed");

        format!("sha256-{}", enc.into_inner())
    }

    pub fn to_plain(&self) -> String {
        base16::encode_lower(&self.0)
    }
}

fn deserialize_from_string<'a>()
-> impl nom::Parser<&'a [u8], Output = NarHash, Error = Error<&'a [u8]>> {
    let sha256_hash = (
        nom::bytes::complete::tag("sha256-"),
        nom::combinator::rest
            .map(ToOwned::to_owned)
            .map_res(|bytes| String::from_utf8(bytes).into())
            .map_res(|bytes| {
                let mut hash = Vec::with_capacity(32);
                base64::engine::general_purpose::STANDARD
                    .decode_vec(bytes, &mut hash)
                    .map(|_| hash)
            })
            .map_res(|hash| {
                hash.try_into()
                    .map_err(|_| wire::NarHashError::WrongSize(32))
                    .map(|data| NarHash(data))
            }),
    )
        .map(|(_, hash)| hash);
    let plain_hash = nom::combinator::rest
        .map(ToOwned::to_owned)
        .map_res(|bytes| String::from_utf8(bytes).into())
        .map_res(|hash| base16::decode(&hash))
        .map(|hash| NarHash(hash.try_into().unwrap()));

    nom::branch::alt((sha256_hash, plain_hash))
}

impl<'a> NixDeserialize<'a> for NarHash {
    fn deserialize(
        _protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        wire::bytes::with_bytes(deserialize_from_string())
    }
}

impl NixSerialize for NarHash {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        let hash = base16::encode_lower(&self.0);

        hash.serialize(protocol_version, bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let nar_hash =
            NarHash::try_from("sha256-AmhLoypwXno60vijTiT5CzovprGfQuHb4RyjjUY5seA=").unwrap();

        let mut nar_hash_bytes = BytesMut::new();

        nar_hash.serialize(ProtocolVersion::default(), &mut nar_hash_bytes);

        let (remainder, nar_hash_roundtrip) = NarHash::deserialize(ProtocolVersion::default())
            .parse(nar_hash_bytes.as_ref())
            .unwrap();

        assert!(
            remainder.is_empty(),
            "remainder isn't empty, it is {:?}",
            remainder
        );
        assert_eq!(nar_hash_roundtrip, nar_hash);
    }
}
