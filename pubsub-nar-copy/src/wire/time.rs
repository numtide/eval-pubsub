use bytes::{BufMut, BytesMut};
use nom::{IResult, Parser as _};

use crate::wire::{NixDeserialize, NixSerialize, ProtocolVersion};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Time(u64);

impl Time {
    pub fn new(time: u64) -> Time {
        Time(time)
    }
}

impl From<u64> for Time {
    fn from(value: u64) -> Self {
        Time(value)
    }
}

impl From<Time> for u64 {
    fn from(value: Time) -> Self {
        value.0
    }
}

impl<'a> NixDeserialize<'a> for Time {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        _protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        nom::number::le_u64().map(Self)
    }
}

impl NixSerialize for Time {
    fn serialize(&self, _protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        bytes.put_u64_le(self.0);
    }
}
