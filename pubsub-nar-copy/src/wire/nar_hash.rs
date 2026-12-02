use std::io::{Cursor, Write as _};

use bytes::{BufMut as _, BytesMut};
use nom::{IResult, Parser as _};

use crate::wire::{self, NixDeserialize, NixSerialize, ProtocolVersion};

#[derive(PartialEq, Copy, Clone, Debug, Eq)]
pub struct NarHash([u8; 32]);

impl From<&NarHash> for String {
    fn from(value: &NarHash) -> Self {
        value.to_plain()
    }
}

impl NarHash {
    pub fn from_plain<B>(hash: B) -> Result<Self, String>
    where
        B: AsRef<str>,
    {
        let vec = base16::decode(hash.as_ref()).map_err(|err| err.to_string())?;
        let array = vec.try_into().map_err(|err| format!("{:?}", err))?;
        Ok(NarHash(array))
    }

    pub fn from_sri<B>(hash: B) -> Self
    where
        B: AsRef<str>,
    {
        let mut hash = hash.as_ref();
        assert!(hash.starts_with("sha256-"));
        hash = &hash[7..];

        let mut decoder = base64::read::DecoderReader::new(
            Cursor::new(hash),
            &base64::engine::general_purpose::STANDARD,
        );
        let mut hash = BytesMut::with_capacity(32).writer();
        std::io::copy(&mut decoder, &mut hash).unwrap();
        let hash = hash.into_inner();

        Self(hash.as_ref().try_into().unwrap())
    }

    pub fn to_sri(&self) -> String {
        let mut enc =
            base64::write::EncoderStringWriter::new(&base64::engine::general_purpose::STANDARD);
        enc.write_all(&self.0).unwrap();

        format!("sha256-{}", enc.into_inner())
    }

    pub fn to_plain(&self) -> String {
        base16::encode_lower(&self.0)
    }
}

impl<'a> NixDeserialize<'a> for NarHash {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        String::deserialize(protocol_version)
            .map(|hash| base16::decode(&hash).unwrap())
            .map(|hash| NarHash(hash.try_into().unwrap()))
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
        let nar_hash = NarHash::from_sri("sha256-AmhLoypwXno60vijTiT5CzovprGfQuHb4RyjjUY5seA=");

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
