use std::{cmp::min, io::Read};

use nom::{IResult, Parser as _};

use crate::wire::{self, NixDeserialize, ProtocolVersion};

#[derive(Debug)]
pub struct Nar {
    pub bytes: Vec<u8>,
}

impl From<Vec<u8>> for Nar {
    fn from(value: Vec<u8>) -> Self {
        Nar { bytes: value }
    }
}

impl<'a> NixDeserialize<'a> for Nar {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        nom::combinator::recognize(move |input| {
            let (input, _) = wire::bytes::tag(&b"nix-archive-1"[..]).parse(input)?;
            deserialize_nar_obj(protocol_version).parse(input)
        })
        .map(Vec::from)
        .map(|bytes| Self { bytes })
    }
}

fn deserialize_regular(_protocol_version: ProtocolVersion) -> impl Fn(&[u8]) -> IResult<&[u8], ()> {
    move |input| {
        let (input, _) = wire::bytes::tag(&b"type"[..]).parse(input)?;
        let (input, _) = wire::bytes::tag(&b"regular"[..]).parse(input)?;
        let (input, _) = nom::combinator::opt(|input| {
            let (input, _) = wire::bytes::tag(&b"executable"[..]).parse(input)?;
            wire::bytes::tag(&b""[..]).parse(input)
        })
        .parse(input)?;
        let (input, _) = nom::branch::alt((
            wire::bytes::tag(&b"content"[..]),
            wire::bytes::tag(&b"contents"[..]),
        ))
        .parse(input)?;

        let (input, _) = wire::bytes::with_bytes(nom::combinator::rest).parse(input)?;

        Ok((input, ()))
    }
}

fn deserialize_symlink(_protocol_version: ProtocolVersion) -> impl Fn(&[u8]) -> IResult<&[u8], ()> {
    move |input| {
        let (input, _) = wire::bytes::tag(&b"type"[..]).parse(input)?;
        let (input, _) = wire::bytes::tag(&b"symlink"[..]).parse(input)?;
        let (input, _) = wire::bytes::tag(&b"target"[..]).parse(input)?;
        let (input, _) = wire::bytes::with_bytes(nom::combinator::rest).parse(input)?;

        Ok((input, ()))
    }
}

fn deserialize_directory(
    protocol_version: ProtocolVersion,
) -> impl Fn(&[u8]) -> IResult<&[u8], ()> {
    move |input| {
        let (input, _) = wire::bytes::tag(&b"type"[..]).parse(input)?;
        let (input, _) = wire::bytes::tag(&b"directory"[..]).parse(input)?;

        let (input, _) =
            nom::multi::many0(deserialize_directory_entry(protocol_version)).parse(input)?;

        Ok((input, ()))
    }
}

fn deserialize_directory_entry(
    protocol_version: ProtocolVersion,
) -> impl Fn(&[u8]) -> IResult<&[u8], ()> {
    move |input| {
        let (input, _) = wire::bytes::tag(&b"entry"[..]).parse(input)?;

        let (input, _) = wire::bytes::tag(&b"("[..]).parse(input)?;

        let (input, _) = wire::bytes::tag(&b"name"[..]).parse(input)?;
        let (input, _name) = wire::bytes::with_bytes(nom::combinator::rest).parse(input)?;

        let (input, _) = wire::bytes::tag(&b"node"[..]).parse(input)?;
        let (input, _) = deserialize_nar_obj(protocol_version).parse(input)?;

        let (input, _) = wire::bytes::tag(&b")"[..]).parse(input)?;
        Ok((input, ()))
    }
}

fn deserialize_nar_obj_inner<'a>(
    protocol_version: ProtocolVersion,
) -> impl Fn(&[u8]) -> IResult<&[u8], ()> {
    move |input| {
        nom::branch::alt((
            deserialize_regular(protocol_version),
            deserialize_symlink(protocol_version),
            deserialize_directory(protocol_version),
        ))
        .parse(input)
    }
}

fn deserialize_nar_obj(protocol_version: ProtocolVersion) -> impl Fn(&[u8]) -> IResult<&[u8], ()> {
    move |input| {
        let (input, _) = wire::bytes::tag(&b"("[..]).parse(input)?;
        let (input, _nar_obj) = deserialize_nar_obj_inner(protocol_version).parse(input)?;
        let (input, _) = wire::bytes::tag(&b")"[..]).parse(input)?;

        Ok((input, ()))
    }
}

#[cfg(test)]
mod tests {
    use pubsub_util::init_logger;

    use super::*;

    #[test]
    fn deserialize() {
        init_logger();
        let data = include_bytes!("flake.nar");

        let (input, nar) = Nar::deserialize(ProtocolVersion::default())
            .parse(data)
            .unwrap();

        assert_eq!(data.len(), nar.bytes.len());
        assert!(input.is_empty());
    }
}
