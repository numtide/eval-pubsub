use std::cmp::min;

use async_stream::stream;
use bytes::BufMut;
use futures::Stream;
use pubsub_proto::pubsub::nar_copy::{self, nar_copy_client};
use pubsub_util::measure_speed;
use tonic::transport::Channel;

use crate::wire;

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("encountered an Io error {0:?}")]
    Io(#[from] std::io::Error),
    #[error("encountered a Grpc transport error {0:?}")]
    GrpcTransport(#[from] tonic::transport::Error),
    #[error("encountered a Grpc status error {0:?}")]
    GrpcStatus(#[from] tonic::Status),
    #[error("chunk missing at offset {offset}")]
    ChunkMissing { offset: u64 },
    #[error("chunk missing at offset {offset}")]
    ChunkOutOfOrder { offset: u64 },
    #[error("during value conversion {0:}")]
    TryFrom(String),
}

#[derive(Clone, Debug)]
pub struct Client<C> {
    tonic_client: nar_copy_client::NarCopyClient<C>,
}

trait StatusIntoOption {
    type Item;
    fn into_option(self) -> Result<Option<Self::Item>, tonic::Status>;
}

impl<A> StatusIntoOption for Result<A, tonic::Status> {
    type Item = A;
    fn into_option(self) -> Result<Option<A>, tonic::Status> {
        match self {
            Ok(res) => Ok(Some(res)),
            Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }
}

const CHUNK_SIZE: u64 = 1024 * 1024;

impl Client<Channel> {
    pub async fn new<S>(address: S) -> Result<Self, Error>
    where
        S: AsRef<str>,
    {
        nar_copy_client::NarCopyClient::connect(address.as_ref().to_owned())
            .await
            .map(|tonic_client| Client { tonic_client })
            .map_err(Into::into)
    }

    pub async fn download_nar_info(
        &mut self,
        hash: wire::StorePathHash,
    ) -> Result<Option<wire::ValidPathInfo>, Error> {
        let response = self
            .tonic_client
            .download_nar_info(tonic::Request::new(nar_copy::DownloadNarInfoRequest {
                hash: (&hash).into(),
            }))
            .await
            .into_option()?;

        match response.and_then(|response| response.into_inner().nar_info) {
            Some(nar_info) => Ok(Some(nar_info.try_into().map_err(Error::TryFrom)?)),
            None => Ok(None),
        }
    }

    pub async fn download_nar(
        &mut self,
        hash: wire::StorePathHash,
    ) -> Result<Option<(wire::ValidPathInfo, wire::Nar)>, Error> {
        let nar_info = self.download_nar_info(hash).await?;

        match nar_info {
            Some(nar_info) => {
                let mut nar_buf = Vec::new();
                nar_buf.resize(nar_info.info.nar_size as usize, 0);

                let response = self
                    .tonic_client
                    .download_nar(tonic::Request::new(nar_copy::DownloadNarRequest {
                        chunk_size: CHUNK_SIZE as u64,
                        hash: Into::<String>::into(&hash),
                    }))
                    .await
                    .into_option()?;
                match response {
                    Some(mut response) => {
                        let (size, speed, (nar_info, nar)) = measure_speed(async {
                            let stream = response.get_mut();

                            let mut ix = 0;
                            while let Some(next_message) = stream.message().await? {
                                match &next_message.nar_chunk {
                                    Some(nar_chunk) => {
                                        if nar_chunk.offset != ix * CHUNK_SIZE {
                                            return Err(Error::ChunkOutOfOrder {
                                                offset: nar_chunk.offset,
                                            });
                                        }

                                        let mut reader = &nar_chunk.body[..];
                                        let start = nar_chunk.offset as usize;
                                        let end = min(
                                            (nar_chunk.offset + CHUNK_SIZE) as usize,
                                            nar_buf.len(),
                                        );
                                        let mut writer = &mut nar_buf[..][start..end];
                                        std::io::copy(&mut reader, &mut writer)?;
                                        ix += 1;
                                    }
                                    None => {
                                        return Err(Error::ChunkMissing {
                                            offset: ix * CHUNK_SIZE,
                                        });
                                    }
                                }
                            }

                            Ok((nar_buf.len(), (nar_info, wire::Nar::from(nar_buf))))
                        })
                        .await?;
                        log::debug!(
                            "read {} ({:.2}) over GRPC at {:.2} MiB/s",
                            nar_info.path,
                            size,
                            speed
                        );

                        Ok(Some((nar_info, nar)))
                    }
                    None => Ok(None),
                }
            }
            None => Ok(None),
        }
    }

    async fn nar_info_nar_stream(
        nar_info: wire::ValidPathInfo,
        nar: wire::Nar,
    ) -> impl Stream<Item = nar_copy::UploadNarRequest> {
        stream! {
            yield nar_copy::UploadNarRequest {
                r#type: Some(nar_copy::upload_nar_request::Type::NarInfo(nar_info.into()))
            };

            for (ix, chunk) in nar.bytes.chunks(CHUNK_SIZE as usize).enumerate() {
                yield nar_copy::UploadNarRequest {
                    r#type: Some(nar_copy::upload_nar_request::Type::NarChunk(
                        nar_copy::NarChunk {
                            offset: (ix * CHUNK_SIZE as usize) as u64,
                            body: chunk.to_owned()
                        }
                    ))
                }
            }
        }
    }

    pub async fn upload_nar(
        &mut self,
        nar_info: wire::ValidPathInfo,
        nar: wire::Nar,
    ) -> Result<(), Error> {
        let (size, speed, store_path) = measure_speed::<_, _, Error>(async {
            let nar_size = nar.bytes.len();
            let store_path = nar_info.path.clone();
            self.tonic_client
                .upload_nar(Self::nar_info_nar_stream(nar_info, nar).await)
                .await?;

            Ok((nar_size, store_path))
        })
        .await?;

        log::debug!(
            "wrote {} ({:.2}) over GRPC at {:.2} MiB/s",
            store_path,
            size,
            speed
        );

        Ok(())
    }
}
