use bytes::{Buf, BytesMut};
use nom::Parser as _;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

use crate::wire::{self, NixDeserialize, NixSerialize, ProtocolVersion};

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("encountered an IO error {0:?}")]
    Io(#[from] std::io::Error),
    #[error("encountered a unrecoverable Nom failure")]
    NomFailure(#[from] nom::Err<nom::error::Error<Vec<u8>>>),
}

pub struct FramedNixWriter<W> {
    write_buffer: BytesMut,
    writer: W,
}

impl<W> FramedNixWriter<W> {
    pub fn new(writer: W) -> Self {
        let write_buffer = BytesMut::new();

        FramedNixWriter {
            write_buffer,
            writer,
        }
    }
}

impl<W> FramedNixWriter<W>
where
    W: AsyncWrite + Unpin,
{
    pub async fn write<A>(
        &mut self,
        protocol_version: ProtocolVersion,
        value: &A,
    ) -> Result<(), Error>
    where
        A: NixSerialize,
    {
        value.serialize(protocol_version, &mut self.write_buffer);
        self.writer.write_all_buf(&mut self.write_buffer).await?;
        self.write_buffer.truncate(0);

        Ok(())
    }

    pub async fn flush(&mut self) -> Result<(), Error> {
        Ok(self.writer.flush().await?)
    }
}

pub struct FramedNixReader<R> {
    read_buffer: BytesMut,
    reader: R,
}

impl<R> FramedNixReader<R> {
    pub fn new(reader: R) -> Self {
        let read_buffer = BytesMut::new();

        FramedNixReader {
            read_buffer,
            reader,
        }
    }
}

impl<R> FramedNixReader<R>
where
    R: AsyncRead + Unpin,
{
    pub async fn get_u64_le(&mut self) -> Result<u64, Error> {
        while self.read_buffer.len() < size_of::<u64>() {
            self.reader.read_buf(&mut self.read_buffer).await?;
        }

        let res = self.read_buffer.get_u64_le();
        Ok(res)
    }

    pub async fn nar_read(&mut self) -> Result<wire::Nar, Error> {
        let mut deserializer = wire::NarDeserializer::new();
        loop {
            let res = deserializer
                .parse(&self.read_buffer)
                .map_err(|err| err.to_owned());
            match res {
                Ok((input, ok)) => {
                    let _ = self
                        .read_buffer
                        .split_to(self.read_buffer.len() - input.len());
                    break Ok(ok);
                }
                Err(nom::Err::Incomplete(_)) => {
                    let _ = self.reader.read_buf(&mut self.read_buffer).await?;
                }
                Err(err @ nom::Err::Error(_)) => break Err(Error::NomFailure(err)),
                Err(err @ nom::Err::Failure(_)) => {
                    break Err(Error::NomFailure(err));
                }
            }
        }
    }

    pub async fn nom_read<A>(&mut self, protocol_version: ProtocolVersion) -> Result<A, Error>
    where
        A: for<'a> NixDeserialize<'a, Error = nom::error::Error<&'a [u8]>>
            + Sized
            + std::fmt::Debug,
    {
        loop {
            let res = A::deserialize(protocol_version)
                .parse(&self.read_buffer)
                .map_err(|err| err.to_owned());
            match res {
                Ok((input, ok)) => {
                    let _ = self
                        .read_buffer
                        .split_to(self.read_buffer.len() - input.len());
                    break Ok(ok);
                }
                Err(nom::Err::Incomplete(_)) => {
                    let _ = self.reader.read_buf(&mut self.read_buffer).await?;
                }
                Err(err @ nom::Err::Error(_)) => break Err(Error::NomFailure(err)),
                Err(err @ nom::Err::Failure(_)) => {
                    break Err(Error::NomFailure(err));
                }
            }
        }
    }
}
