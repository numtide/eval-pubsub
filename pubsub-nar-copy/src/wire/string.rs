use bytes::BytesMut;
use nom::Parser;

use crate::wire::{self, Error, NixDeserialize, NixSerialize, ProtocolVersion};

impl<'a> NixDeserialize<'a> for String {
    fn deserialize(
        _protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        wire::bytes::with_bytes(
            nom::combinator::rest
                .map(ToOwned::to_owned)
                .map_res(|bytes| String::from_utf8(bytes).into()),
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
