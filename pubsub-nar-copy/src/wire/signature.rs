use base64::Engine as _;
use bytes::{BufMut, Bytes, BytesMut};
use nom::{IResult, Parser as _};
use std::io::{Cursor, Read};

use crate::wire::{self, NixDeserialize, NixSerialize, ProtocolVersion};

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Signature {
    name: String,
    signature: Bytes,
}

impl From<&Signature> for String {
    fn from(value: &Signature) -> Self {
        let signature = base64::engine::general_purpose::STANDARD.encode(&value.signature.as_ref());
        format!("{}:{}", value.name, signature)
    }
}

impl TryFrom<&str> for Signature {
    type Error = String;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let mut value_split = value.split(':');

        if let Some(name) = value_split.next() {
            if let Some(sig) = value_split.next() {
                if let None = value_split.next() {
                    let sig = Cursor::new(sig);
                    let mut decoder = base64::read::DecoderReader::new(
                        sig,
                        &base64::engine::general_purpose::STANDARD,
                    );
                    let sig = BytesMut::new();
                    let mut writer = sig.writer();
                    std::io::copy(&mut decoder, &mut writer)
                        .map_err(|_| "IO copy error".to_owned())?;
                    let sig = writer.into_inner();

                    return Ok(Self {
                        name: name.to_owned(),
                        signature: sig.freeze(),
                    });
                }
            }
        }

        return Err(format!(
            "signature didn't have exactly two ':' delimited segments {}",
            value
        ));
    }
}

impl TryFrom<String> for Signature {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Ok(TryFrom::try_from(value.as_str())?)
    }
}

impl Signature {
    pub fn new<S>(name: S, signature: Bytes) -> Signature
    where
        S: Into<String>,
    {
        Self {
            name: name.into(),
            signature: signature.into(),
        }
    }

    pub fn new_from_base64<S, B>(name: S, signature: B) -> Signature
    where
        S: Into<String>,
        B: AsRef<[u8]>,
    {
        let mut reader = Cursor::new(signature);
        let mut decoder = base64::read::DecoderReader::new(
            &mut reader,
            &base64::engine::general_purpose::STANDARD,
        );

        let bytes = BytesMut::new();
        let mut writer = bytes.writer();
        std::io::copy(&mut decoder, &mut writer).unwrap();
        let bytes = writer.into_inner();

        Signature::new(name, bytes.freeze())
    }
}

impl<'a> NixDeserialize<'a> for Signature {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        _protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        |input| {
            let (input, (name, signature)) =
                wire::bytes::with_bytes(nom::sequence::separated_pair(
                    nom::bytes::complete::is_not(":"),
                    nom::bytes::complete::tag(":"),
                    nom::combinator::rest,
                ))
                .parse(input)?;

            Ok((
                input,
                Self::new_from_base64(std::str::from_utf8(name).unwrap(), signature),
            ))
        }
    }
}
impl NixSerialize for Signature {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        let mut output = BytesMut::new();
        output.put_slice(self.name.as_bytes());
        output.put_slice(b":");

        let sig = BytesMut::new();
        let sig = sig.writer();
        let mut encoder =
            base64::write::EncoderWriter::new(sig, &base64::engine::general_purpose::STANDARD);
        std::io::copy(&mut Cursor::new(&self.signature), &mut encoder).unwrap();
        let sig = encoder.finish().unwrap();

        output.put_slice(sig.get_ref());

        output.serialize(protocol_version, bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_roundtrip() {
        let signature = Signature::new_from_base64(
            "buildbot.in.redalder.org",
            // b"MahFtP9vE7Mu9mD4aJrbgQN8XQMC5aJOZhUj32/TZJ72FunPAjPiuSBzdAJ+u1OARL7wfkdiLuM82/rxU3o8CA==",
            b"QsY+RklsqFc+U0JI1x8KxJCZvo54+S+eP0VaRI8pGKVjP6jbubkNK6LZ/hyUH2H6rXFP7M5rt5tqOJcZ+qYECg=="
        );

        let signature_string: String = (&signature).into();
        let signature_roundtrip: Signature = Signature::try_from(signature_string).unwrap();

        assert_eq!(signature_roundtrip, signature);
    }

    #[test]
    fn roundtrip() {
        let signature = Signature::new_from_base64(
            "buildbot.in.redalder.org",
            // b"MahFtP9vE7Mu9mD4aJrbgQN8XQMC5aJOZhUj32/TZJ72FunPAjPiuSBzdAJ+u1OARL7wfkdiLuM82/rxU3o8CA==",
            b"QsY+RklsqFc+U0JI1x8KxJCZvo54+S+eP0VaRI8pGKVjP6jbubkNK6LZ/hyUH2H6rXFP7M5rt5tqOJcZ+qYECg=="
        );

        let mut signature_bytes = BytesMut::new();

        signature.serialize(ProtocolVersion::default(), &mut signature_bytes);

        let (remainder, signature_roundtrip) = Signature::deserialize(ProtocolVersion::default())
            .parse(&signature_bytes)
            .unwrap();

        assert!(
            remainder.is_empty(),
            "remainder isn't empty, it is {:?}",
            remainder
        );
        assert_eq!(signature, signature_roundtrip);
    }
}
