use nom::Parser as _;

use crate::wire::{Error, NixDeserialize, Size};

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct TraceLine {
    have_pos: Size,
    hint: String,
}

impl<'a> NixDeserialize<'a> for TraceLine {
    fn deserialize(
        protocol_version: super::ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        (
            Size::deserialize(protocol_version),
            String::deserialize(protocol_version),
        )
            .map(|(have_pos, hint)| Self { have_pos, hint })
    }
}
