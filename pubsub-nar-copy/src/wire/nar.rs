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

pub struct NarDeserializer {
    cursor: usize,
    stack: Vec<NarParserStep>,
}

impl NarDeserializer {
    pub fn new() -> Self {
        Self {
            cursor: 0,
            stack: vec![NarParserStep::Nar],
        }
    }

    pub fn parse<'a>(
        &mut self,
        data: &'a [u8],
    ) -> nom::IResult<&'a [u8], Nar, nom::error::Error<&'a [u8]>> {
        while !self.stack.is_empty() {
            let (remainder, _) = advance(&mut self.stack, &data[self.cursor..])?;
            self.cursor = data.len() - remainder.len();
        }

        Ok((
            &data[self.cursor..],
            Nar {
                bytes: Vec::from(&data[0..self.cursor]),
            },
        ))
    }
}

#[derive(Debug, Copy, Clone)]
pub enum NarParserStep {
    Marker { tag: &'static [u8] }, // str(tag)
    Consume { tag: &'static str }, // str($tag)

    Nar,         // nar
    NarObj,      // Marker("("), NarObjInner, Marker(")")
    NarObjInner, // Marker("type") , NarObjType
    NarObjType,  /* str("regular"), Regular
                 | str("symlink"), Symlink
                 | str("directory"), Directory */
    Regular,             // [ str("executable"), str("") ], Marker("contents"), Contents
    Symlink,             // Marker("target"), SymlinkTarget
    Directory,           // DirectoryEntry
    DirectoryEntry, // Marker("entry"), Marker("("), Marker("name"), Name, Marker("entry"), NarObj, Marker(")"), MaybeDirectoryEntry
    MaybeDirectoryEntry, // str("entry") -> DirectoryEntry
}

fn split_result<I, O, E>(result: IResult<I, O, E>) -> Result<IResult<I, O, E>, E> {
    match result {
        Ok(ok) => Ok(Ok(ok)),
        Err(err @ nom::Err::Incomplete(_)) => Ok(Err(err)),
        Err(err @ nom::Err::Error(_)) => Ok(Err(err)),
        Err(nom::Err::Failure(err)) => Err(err),
    }
}

fn advance<'a, 'b>(
    state: &'a mut Vec<NarParserStep>,
    input: &'b [u8],
) -> IResult<&'b [u8], (), nom::error::Error<&'b [u8]>> {
    let input = if let Some(step) = state.last() {
        match *step {
            NarParserStep::Marker { tag } => {
                let (input, _) = wire::bytes::tag(tag).parse(input)?;
                state.pop();
                Ok(input)
            }
            NarParserStep::Consume { tag: _ } => {
                let (input, _) = wire::bytes::with_bytes(nom::combinator::rest).parse(input)?;
                state.pop();
                Ok(input)
            }

            NarParserStep::Nar => {
                state.pop();
                state.push(NarParserStep::NarObj);
                state.push(NarParserStep::Marker {
                    tag: b"nix-archive-1",
                });
                Ok(input)
            }
            NarParserStep::NarObj => {
                state.pop();
                state.push(NarParserStep::Marker { tag: b")" });
                state.push(NarParserStep::NarObjInner);
                state.push(NarParserStep::Marker { tag: b"(" });

                Ok(input)
            }
            NarParserStep::NarObjInner => {
                state.pop();
                state.push(NarParserStep::NarObjType);
                state.push(NarParserStep::Marker { tag: b"type" });

                Ok(input)
            }
            NarParserStep::NarObjType => {
                let (input, tag) = nom::branch::alt((
                    wire::bytes::tag(&b"regular"[..]),
                    wire::bytes::tag(&b"symlink"[..]),
                    wire::bytes::tag(&b"directory"[..]),
                ))
                .parse(input)?;

                state.pop();
                match tag {
                    b"regular" => state.push(NarParserStep::Regular),
                    b"symlink" => state.push(NarParserStep::Symlink),
                    b"directory" => state.push(NarParserStep::Directory),
                    _ => unreachable!(),
                }

                Ok(input)
            }
            NarParserStep::Regular => {
                let (input, _) = nom::combinator::opt((
                    wire::bytes::tag(&b"executable"[..]),
                    wire::bytes::tag(&b""[..]),
                ))
                .parse(input)?;
                state.pop();
                state.push(NarParserStep::Consume { tag: "contents" });
                state.push(NarParserStep::Marker { tag: b"contents" });

                Ok(input)
            }
            NarParserStep::Symlink => {
                state.pop();
                state.push(NarParserStep::Consume { tag: "target" });
                state.push(NarParserStep::Marker { tag: b"target" });

                Ok(input)
            }
            NarParserStep::Directory => {
                state.pop();
                state.push(NarParserStep::DirectoryEntry);

                Ok(input)
            }
            NarParserStep::DirectoryEntry => {
                state.pop();
                state.push(NarParserStep::MaybeDirectoryEntry);
                state.push(NarParserStep::Marker { tag: b")" });
                state.push(NarParserStep::NarObj);
                state.push(NarParserStep::Marker { tag: b"node" });
                state.push(NarParserStep::Consume { tag: "name" });
                state.push(NarParserStep::Marker { tag: b"name" });
                state.push(NarParserStep::Marker { tag: b"(" });
                state.push(NarParserStep::Marker { tag: b"entry" });

                Ok(input)
            }
            NarParserStep::MaybeDirectoryEntry => {
                let (input, has_next) =
                    nom::combinator::peek(nom::combinator::opt(wire::bytes::tag(&b"entry"[..])))
                        .parse(input)?;
                state.pop();
                if has_next.is_some() {
                    state.push(NarParserStep::DirectoryEntry);
                }

                Ok(input)
            }
        }
    } else {
        Ok(input)
    }?;

    Ok((input, ()))
}

#[cfg(test)]
mod tests {
    use pubsub_util::init_logger;

    use super::*;

    #[test]
    fn deserialize() {
        init_logger();
        let data = include_bytes!("flake.nar");

        let mut deserializer = NarDeserializer::new();

        let (input, nar) = deserializer.parse(data).unwrap();

        assert_eq!(data.len(), nar.bytes.len());
        assert!(input.is_empty());
    }
}
