use nom::Parser as _;

use crate::wire::{Error, NixDeserialize};

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Size(u64);

impl<'a> NixDeserialize<'a> for Size {
    fn deserialize(
        _protocol_version: super::ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        nom::number::le_u64().map(Self)
    }
}
