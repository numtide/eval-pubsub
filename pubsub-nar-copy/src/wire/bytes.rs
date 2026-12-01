use std::{
    cmp::min,
    marker::PhantomData,
    num::{NonZeroU64, NonZeroUsize},
};

use bytes::{BufMut, Bytes, BytesMut};
use nom::{Compare, IResult, Mode as _, Parser as _, error::ParseError as _, number::Endianness};

use crate::wire::{NixDeserialize, NixSerialize, ProtocolVersion};

pub struct Unpadded<A>(pub A);

pub struct WithBytes<F> {
    parser: F,
    padding: bool,
}

pub fn with_bytes<I, O, E: nom::error::ParseError<I>, F>(
    parser: F,
) -> impl nom::Parser<I, Output = O, Error = E>
where
    F: nom::Parser<I, Error = E, Output = O>,
    I: nom::Input<Item = u8> + std::fmt::Debug,
{
    WithBytes {
        parser,
        padding: true,
    }
}

pub fn with_bytes_unpadded<I, O, E: nom::error::ParseError<I>, F>(
    parser: F,
) -> impl nom::Parser<I, Output = O, Error = E>
where
    F: nom::Parser<I, Error = E, Output = O>,
    I: nom::Input<Item = u8> + std::fmt::Debug,
{
    WithBytes {
        parser,
        padding: false,
    }
}

pub fn tag<I, E: nom::error::ParseError<I>, T>(
    string: T,
) -> impl nom::Parser<I, Output = I, Error = E>
where
    I: nom::Input<Item = u8> + Compare<T> + std::fmt::Debug,
    T: nom::Input<Item = u8> + Clone,
{
    with_bytes(nom::bytes::complete::tag(string))
}

impl<I, F> nom::Parser<I> for WithBytes<F>
where
    I: nom::Input<Item = u8> + std::fmt::Debug,
    F: nom::Parser<I>,
    F::Error: nom::error::ParseError<I>,
{
    type Output = F::Output;
    type Error = F::Error;

    fn process<OM>(&mut self, input: I) -> nom::PResult<OM, I, Self::Output, Self::Error>
    where
        OM: nom::OutputMode,
    {
        // log::debug!(
        //     "reading bytes from {:?}",
        //     &input.take(min(20, input.input_len()))
        // );

        let (i, mut size) = nom::number::u64(Endianness::Little).process::<nom::OutputM<
            nom::Emit,
            OM::Error,
            OM::Incomplete,
        >>(input)?;

        let padding = if self.padding {
            calculate_padding(size)
        } else {
            0
        };
        size += padding;

        if let Some(needed) = (size as usize)
            .checked_sub(i.input_len())
            .and_then(NonZeroUsize::new)
        {
            Err(nom::Err::Incomplete(nom::Needed::Size(needed)))
        } else {
            let (input, bytes) = i.take_split(size as usize - padding as usize);

            let (unconsumed, value) = self.parser.process::<OM>(bytes)?;
            if unconsumed.input_len() != 0 as usize {
                return Err(nom::Err::Error(OM::Error::bind(|| {
                    <F as nom::Parser<I>>::Error::from_error_kind(
                        unconsumed,
                        nom::error::ErrorKind::Eof,
                    )
                })));
            } else {
                Ok((input.take_from(padding as usize), value))
            }
        }
    }
}

fn serialize_slice_u8(
    value: &[u8],
    _protocol_version: ProtocolVersion,
    bytes: &mut BytesMut,
    padding: bool,
) {
    let size = value.len();
    let padding = if padding {
        calculate_padding(size as u64)
    } else {
        0
    };
    bytes.reserve(size_of::<u64>() + size + padding as usize);

    bytes.put_u64_le(size as u64);
    bytes.put_slice(value);
    for _ in 0..padding {
        assert!(padding != 0);
        bytes.put_u8(0);
    }
}

impl NixSerialize for BytesMut {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        <&[u8] as NixSerialize>::serialize(&self.as_ref(), protocol_version, bytes);
    }
}

impl NixSerialize for &[u8] {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        serialize_slice_u8(self, protocol_version, bytes, true)
    }
}

impl NixSerialize for Unpadded<BytesMut> {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        <Unpadded<&[u8]> as NixSerialize>::serialize(
            &Unpadded(self.0.as_ref()),
            protocol_version,
            bytes,
        );
    }
}

impl NixSerialize for Unpadded<&[u8]> {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        serialize_slice_u8(self.0, protocol_version, bytes, false)
    }
}

pub fn calculate_padding(size: u64) -> u64 {
    ((size as usize + 7) & !7usize) as u64 - size
}
