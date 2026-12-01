use bytes::BytesMut;
use nom::Parser;

use crate::{
    wire::ProtocolVersion,
    wire::{self, NixDeserialize, NixSerialize},
};

impl<'a> NixDeserialize<'a> for String {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        _protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        wire::bytes::with_bytes(
            nom::combinator::rest
                .map(ToOwned::to_owned)
                .map(|bytes| String::from_utf8(bytes).unwrap()),
        )
    }
}

impl NixSerialize for &str {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        self.as_bytes().serialize(protocol_version, bytes);
    }
}

impl NixSerialize for &String {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        self.as_str().serialize(protocol_version, bytes);
    }
}

impl NixSerialize for String {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        self.as_str().serialize(protocol_version, bytes);
    }
}
