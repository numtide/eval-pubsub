use nom::Parser as _;

use crate::wire::NixDeserialize;

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Size(u64);

impl<'a> NixDeserialize<'a> for Size {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        _protocol_version: super::ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        nom::number::le_u64().map(Self)
    }
}
