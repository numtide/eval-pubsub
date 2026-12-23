pub mod bytes;
mod error;
mod nar;
mod nar_hash;
mod operation;
mod opt_store_path;
mod protocol_version;
mod signature;
mod size;
mod store_path;
mod store_path_hash;
mod string;
mod time;
mod trace_line;
mod trust;
mod unkeyed_valid_path_info;
mod valid_path_info;
mod verbosity;

use std::{borrow::Borrow, rc::Rc};

use ::bytes::{BufMut, BytesMut};
use nom::Parser as _;

pub use error::*;
pub use nar::*;
pub use nar_hash::*;
pub use operation::*;
pub use opt_store_path::*;
pub use protocol_version::*;
pub use signature::*;
pub use size::*;
pub use store_path::*;
pub use store_path_hash::*;
pub use time::*;
pub use trace_line::*;
pub use trust::*;
pub use unkeyed_valid_path_info::*;
pub use valid_path_info::*;
pub use verbosity::*;

#[derive(thiserror::Error, Debug, Clone)]
pub enum NarHashError {
    #[error("invalid base 16 data: {0:?}")]
    InvalidBase16(base16::DecodeError),
    #[error("invalid base 64 data: {0:?}")]
    InvalidBase64(base64::DecodeError),
    #[error("wrong size, wanted {0}")]
    WrongSize(usize),
}

#[derive(thiserror::Error, Debug, Clone)]
pub struct Pos<I, E> {
    pub input: I,
    pub kind: nom::error::ErrorKind,
    pub error: E,
}

#[derive(thiserror::Error, Debug, Clone)]
pub enum Error<I> {
    #[error("nom error {0:?}")]
    Nom(nom::error::Error<I>),
    #[error("utf8 failure")]
    Utf8(Pos<I, std::string::FromUtf8Error>),
    #[error("invalid store path hash {0:?}")]
    StorePath(Pos<I, ()>),
    #[error("invalid nar hash {0:?}")]
    NarHash(Pos<I, NarHashError>),
    #[error("invalid operation {0:?}")]
    Operation(Pos<I, u64>),
    #[error("invalid protocol version {0:?}")]
    ProtocolVersion(Pos<I, (u8, u8)>),
}

impl<I> nom::error::FromExternalError<I, (u8, u8)> for Error<I> {
    fn from_external_error(input: I, kind: nom::error::ErrorKind, e: (u8, u8)) -> Self {
        Error::ProtocolVersion(Pos {
            input,
            kind,
            error: e,
        })
    }
}

impl<I> nom::error::FromExternalError<I, std::string::FromUtf8Error> for Error<I> {
    fn from_external_error(
        input: I,
        kind: nom::error::ErrorKind,
        e: std::string::FromUtf8Error,
    ) -> Self {
        Error::Utf8(Pos {
            input,
            kind,
            error: e,
        })
    }
}

impl<I> nom::error::FromExternalError<I, base16::DecodeError> for Error<I> {
    fn from_external_error(input: I, kind: nom::error::ErrorKind, e: base16::DecodeError) -> Self {
        Error::NarHash(Pos {
            input,
            kind,
            error: NarHashError::InvalidBase16(e),
        })
    }
}

impl<I> nom::error::FromExternalError<I, base64::DecodeError> for Error<I> {
    fn from_external_error(input: I, kind: nom::error::ErrorKind, e: base64::DecodeError) -> Self {
        Error::NarHash(Pos {
            input,
            kind,
            error: NarHashError::InvalidBase64(e),
        })
    }
}

impl<I> nom::error::FromExternalError<I, NarHashError> for Error<I> {
    fn from_external_error(input: I, kind: nom::error::ErrorKind, e: NarHashError) -> Self {
        Error::NarHash(Pos {
            input,
            kind,
            error: e,
        })
    }
}

impl<E> Pos<&[u8], E> {
    fn cloned(self) -> Pos<Vec<u8>, E> {
        Pos {
            input: self.input.to_owned(),
            kind: self.kind,
            error: self.error,
        }
    }
}

impl<I, E> Pos<I, E> {
    fn append(input: I, kind: nom::error::ErrorKind, other: Self) -> Self {
        Self {
            input,
            kind,
            error: other.error,
        }
    }
}

impl<I> nom::error::ParseError<I> for Error<I> {
    fn from_error_kind(input: I, kind: nom::error::ErrorKind) -> Self {
        Self::Nom(nom::error::Error::from_error_kind(input, kind))
    }

    fn append(input: I, kind: nom::error::ErrorKind, other: Self) -> Self {
        match other {
            Self::Nom(error) => Self::Nom(nom::error::Error::append(input, kind, error)),
            Self::Utf8(pos) => Self::Utf8(Pos::append(input, kind, pos)),
            Error::StorePath(pos) => Self::StorePath(Pos::append(input, kind, pos)),
            Error::NarHash(pos) => Self::NarHash(Pos::append(input, kind, pos)),
            Error::Operation(pos) => Error::Operation(Pos::append(input, kind, pos)),
            Error::ProtocolVersion(pos) => Error::ProtocolVersion(Pos::append(input, kind, pos)),
        }
    }
}

impl Error<&[u8]> {
    /// Converts `Error<&I>` into `Error<I::Owned>` by cloning.
    pub fn cloned(self) -> Error<Vec<u8>> {
        match self {
            Self::Nom(error) => Error::Nom(error.cloned()),
            Self::Utf8(pos) => Error::Utf8(pos.cloned()),
            Error::StorePath(pos) => Error::StorePath(pos.cloned()),
            Error::NarHash(pos) => Error::NarHash(pos.cloned()),
            Error::Operation(pos) => Error::Operation(pos.cloned()),
            Error::ProtocolVersion(pos) => Error::ProtocolVersion(pos.cloned()),
        }
    }
}

pub trait NixDeserialize<'a>
where
    Self: Sized,
{
    fn deserialize(
        protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>>;
}

pub trait NixSerialize
where
    Self: Sized,
{
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut);
}

impl<'a> NixDeserialize<'a> for bool {
    fn deserialize(
        _protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        nom::number::le_u64().map(|ultimate| ultimate > 0)
    }
}

impl NixSerialize for bool {
    fn serialize(&self, _protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        bytes.put_u64_le(if *self { 1 } else { 0 })
    }
}

impl<'a> NixDeserialize<'a> for u64 {
    fn deserialize(
        _protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        nom::number::le_u64()
    }
}

impl NixSerialize for u64 {
    fn serialize(&self, _protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        bytes.put_u64_le(*self)
    }
}
