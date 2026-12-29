// use std::{pin::Pin, sync::Arc};

// use async_stream::stream;
// use bytes::Bytes;
// use futures::Stream;
// use futures::StreamExt as _;
// use pubsub_proto::pubsub::nar_copy;
// use tokio::{
//     io::{AsyncRead, AsyncWrite},
//     sync::RwLock,
// };
// use tonic::async_trait;

// use crate::{
//     nix_client::NixClient,
//     server::Error,
//     wire::{self},
// };

// pub struct BoxedNarStream<'a>(pub Pin<Box<dyn Stream<Item = Bytes> + Send + Sync + 'a>>);

// impl<'a> BoxedNarStream<'a> {
//     // pub fn new<S>(stream: S) -> Self
//     // where
//     //     S: Stream<Item = nar_copy::NarChunk> + Send + Sync + 'a,
//     // {
//     //     BoxedNarStream(Box::pin(stream))
//     // }
// }

// struct NarSourceMultiplexer {
//     sources: Vec<Box<dyn NarSource + Send + Sync>>,
// }

// impl NarSourceMultiplexer {
//     pub async fn new<I>(nar_sources: I) -> Self
//     where
//         I: IntoIterator<Item = Box<dyn NarSource + Send + Sync>>,
//     {
//         NarSourceMultiplexer {
//             sources: nar_sources.into_iter().collect(),
//         }
//     }
// }

// #[async_trait]
// impl NarSource for NarSourceMultiplexer {
//     async fn download_nar_info(
//         &mut self,
//         hash: wire::StorePathHash,
//     ) -> Result<Option<wire::ValidPathInfo>, Error> {
//         for subsource in &mut self.sources {
//             if let Some(nar_info) = subsource.download_nar_info(hash).await? {
//                 return Ok(Some(nar_info));
//             }
//         }

//         return Ok(None);
//     }
//     async fn download_nar<'a>(
//         mut self,
//         hash: wire::StorePathHash,
//         chunk_size: u64,
//     ) -> Result<Option<BoxedNarStream<'a>>, Error> {
//         for subsource in &mut self.sources {
//             if let Some(_nar_info) = subsource.download_nar_info(hash).await? {
//                 if let Some(nar) = subsource.download_nar(hash, chunk_size).await? {
//                     return Ok(Some(nar));
//                 }
//             }
//         }

//         return Ok(None);
//     }
// }

// #[async_trait]
// pub trait NarSource {
//     async fn download_nar_info(
//         &mut self,
//         hash: wire::StorePathHash,
//     ) -> Result<Option<wire::ValidPathInfo>, Error>;
//     async fn download_nar<'a>(
//         self,
//         hash: wire::StorePathHash,
//         chunk_size: u64,
//     ) -> Result<Option<BoxedNarStream<'a>>, Error>;
// }

// pub struct LocalNarSource<RW> {
//     nix_client: NixClient<RW>,
// }

// #[async_trait]
// impl<RW> NarSource for LocalNarSource<RW>
// where
//     RW: AsyncRead + AsyncWrite + Send + Sync + Unpin,
// {
//     async fn download_nar_info(
//         &mut self,
//         hash: wire::StorePathHash,
//     ) -> Result<Option<wire::ValidPathInfo>, Error> {
//         if let Some(path) = self
//             .nix_client
//             .query_path_from_hash_part(hash)
//             .await
//             .map_err(Into::<Error>::into)?
//         {
//             if let Some(info) = self
//                 .nix_client
//                 .query_path_info(&path)
//                 .await
//                 .map_err(Into::<Error>::into)?
//             {
//                 Ok(Some((wire::ValidPathInfo { path, info }).into()))
//             } else {
//                 Ok(None)
//             }
//         } else {
//             Ok(None)
//         }
//     }

//     async fn download_nar<'a>(
//         mut self,
//         hash: wire::StorePathHash,
//         chunk_size: u64,
//     ) -> Result<Option<BoxedNarStream<'a>>, Error> {
//         if let Some(path) = self
//             .nix_client
//             .query_path_from_hash_part(hash)
//             .await
//             .map_err(Into::<Error>::into)?
//         {
//             let nar = self
//                 .nix_client
//                 .nar_from_path(&path)
//                 .await
//                 .map_err(Into::<Error>::into)?;

//             // let s = stream! {
//             //     while let Some(bytes) = nar.next().await {
//             //         yield nar_copy::NarChunk {
//             //             body: todo!(),
//             //             offset: 0
//             //         }
//             //     }
//             // };

//             Ok(Some(BoxedNarStream(Box::pin(nar))))
//         } else {
//             Ok(None)
//         }
//     }
// }

// impl<RW> LocalNarSource<RW> {
//     pub fn new(nix_client: NixClient<RW>) -> Self {
//         LocalNarSource {
//             nix_client: Arc::new(RwLock::new(nix_client)),
//         }
//     }

//     pub fn boxed(self) -> Box<Self> {
//         Box::new(self)
//     }
// }
