use std::{pin::Pin, sync::Arc};

use async_stream::stream;
use futures::Stream;
use pubsub_proto::pubsub::nar_copy;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::RwLock,
};
use tonic::async_trait;

use crate::{
    nix_client::NixClient,
    server::Error,
    wire::{self, ValidPathInfo},
};

#[async_trait]
pub trait NarSource {
    async fn download_nar_info(
        &self,
        hash: wire::StorePathHash,
    ) -> Result<Option<nar_copy::NarInfo>, Error>;
    async fn download_nar(
        &self,
        hash: wire::StorePathHash,
        chunk_size: u64,
    ) -> Result<Option<Pin<Box<dyn Stream<Item = nar_copy::NarChunk> + Send + Sync>>>, Error>;
}

pub struct LocalNarSource<RW> {
    nix_client: Arc<RwLock<NixClient<RW>>>,
}

#[async_trait]
impl<RW> NarSource for LocalNarSource<RW>
where
    RW: AsyncRead + AsyncWrite + Send + Sync + Unpin,
{
    async fn download_nar_info(
        &self,
        hash: wire::StorePathHash,
    ) -> Result<Option<nar_copy::NarInfo>, Error> {
        let mut nix_client = self.nix_client.write().await;

        if let Some(path) = nix_client
            .query_path_from_hash_part(hash)
            .await
            .map_err(Into::<Error>::into)?
        {
            if let Some(info) = nix_client
                .query_path_info(&path)
                .await
                .map_err(Into::<Error>::into)?
            {
                Ok(Some((wire::ValidPathInfo { path, info }).into()))
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }

    async fn download_nar(
        &self,
        hash: wire::StorePathHash,
        chunk_size: u64,
    ) -> Result<Option<Pin<Box<dyn Stream<Item = nar_copy::NarChunk> + Send + Sync>>>, Error> {
        let mut nix_client = self.nix_client.write().await;

        if let Some(path) = nix_client
            .query_path_from_hash_part(hash)
            .await
            .map_err(Into::<Error>::into)?
        {
            let nar = nix_client
                .nar_from_path(&path)
                .await
                .map_err(Into::<Error>::into)?;

            let s = stream! {
                for (ix, chunk) in nar.bytes.chunks(chunk_size as usize).enumerate() {
                    yield nar_copy::NarChunk {
                        offset: ix as u64 * chunk_size,
                        body: chunk.to_vec(),
                    }
                }
            };

            Ok(Some(Box::pin(s)))
        } else {
            Ok(None)
        }
    }
}

impl<RW> LocalNarSource<RW> {
    pub fn new(nix_client: NixClient<RW>) -> Self {
        LocalNarSource {
            nix_client: Arc::new(RwLock::new(nix_client)),
        }
    }

    pub fn boxed(self) -> Box<Self> {
        Box::new(self)
    }
}
