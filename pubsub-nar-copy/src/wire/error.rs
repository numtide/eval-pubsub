use nom::Parser as _;

use crate::wire::{NixDeserialize, TraceLine, size::Size, verbosity::Verbosity};

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NixError {
    r#type: String,
    level: Verbosity,
    name: String,
    msg: String,
    have_pos: Size,
    traces: Vec<TraceLine>,
}

impl<'a> NixDeserialize<'a> for NixError {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        protocol_version: super::ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        (
            String::deserialize(protocol_version),
            Verbosity::deserialize(protocol_version),
            String::deserialize(protocol_version),
            String::deserialize(protocol_version),
            Size::deserialize(protocol_version),
            nom::multi::length_count(
                nom::number::streaming::le_u64,
                TraceLine::deserialize(protocol_version),
            ),
        )
            .map(|(r#type, level, name, msg, have_pos, traces)| Self {
                r#type,
                level,
                name,
                msg,
                have_pos,
                traces,
            })
    }
}
