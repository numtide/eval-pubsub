use std::{path::PathBuf, pin::Pin, str::FromStr, sync::Arc};

use bytes::Bytes;
use futures::{Stream, StreamExt};
use pubsub_nix::{NixClient, wire};
use pubsub_proto::pubsub::nar_copy::{
    self,
    nar_copy_client::{self, NarCopyClient},
};
use pubsub_util::{job_set::JobSet, uuid_interceptor::UuidInterceptor};
use tokio::{
    sync::mpsc::{self},
    task::JoinHandle,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    service::interceptor::InterceptedService,
    transport::{Channel, Endpoint},
};

use crate::reverse_rpc;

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

#[derive(Clone)]
pub struct Client<C> {
    tonic_client: nar_copy_client::NarCopyClient<InterceptedService<C, UuidInterceptor>>,
    job_set: JobSet,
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

/// this function is a bit f*cked, refer to the comments in its definition for an explanation
async fn handle_nar_request(
    request: nar_copy::StreamNarRequest,
    client: &mut NarCopyClient<InterceptedService<Channel, UuidInterceptor>>,
    nix_pool: &mut pubsub_nix::Pool,
) -> nar_copy::StreamNarResponse {
    log::debug!("handling NAR request");
    let hash: wire::StorePathHash = request.hash.try_into().unwrap();
    // we need to get a Nix client from the pool, it'll be later used to stream the NAR out of Nix
    let mut nix_client = nix_pool.get().await.unwrap();
    let store_path = nix_client.query_path_from_hash_part(hash).await.unwrap();

    match store_path {
        Some(store_path) => {
            let nar_info = nix_client.query_path_info(&store_path).await.unwrap();

            match nar_info {
                Some(nar_info) => {
                    // stream the NAR from Nix
                    let nar = NixClient::nar_from_path(nix_client, &store_path)
                        .await
                        .unwrap();
                    log::debug!("got a NAR stream from Nix");

                    // we make a channel, into which we can shove the chunks we get from Nix directly
                    let (nar_tx, nar_rx) = mpsc::channel(1);

                    tokio::join! {
                        async {
                            let mut client = client.clone();
                            // we start the NAR upload request with the channel we created previously
                            client
                                .upload_nar(ReceiverStream::new(nar_rx))
                                .await
                                .unwrap();
                            log::debug!("upload done");
                        },
                        async {
                            let mut nar = nar.map(move |nar_chunk| nar_copy::UploadNarRequest {
                                request_id: request.request_id,
                                nar_chunk: Some(nar_chunk.into()),
                            });
                            log::debug!("showing it down the pipe...");
                            // we feed the NAR stream into the channel one by one
                            while let Some(nar_chunk) = nar.next().await {
                                nar_tx.send(nar_chunk).await.unwrap()
                            }
                            log::debug!("showing it down the pipe done");
                            drop(nar_tx);
                        }
                    };

                    nar_copy::StreamNarResponse {
                        request_id: request.request_id,
                        r#type: Some(nar_copy::stream_nar_response::Type::Success(
                            nar_copy::stream_nar_response::Success {
                                nar_info: Some(
                                    wire::ValidPathInfo::new(store_path, nar_info.clone()).into(),
                                ),
                            },
                        )),
                    }
                }
                None => nar_copy::StreamNarResponse {
                    request_id: request.request_id,
                    r#type: Some(nar_copy::stream_nar_response::Type::Error(
                        nar_copy::stream_nar_response::Error::NotFound.into(),
                    )),
                },
            }
        }
        None => nar_copy::StreamNarResponse {
            request_id: request.request_id,
            r#type: Some(nar_copy::stream_nar_response::Type::Error(
                nar_copy::stream_nar_response::Error::NotFound.into(),
            )),
        },
    }
}

/// this function is a bit f*cked, refer to the comments in its definition for an explanation
async fn handle_nar_info_request(
    request: nar_copy::StreamNarInfoRequest,
    client: &mut NarCopyClient<InterceptedService<Channel, UuidInterceptor>>,
    nix_pool: &mut pubsub_nix::Pool,
) -> nar_copy::StreamNarInfoResponse {
    log::debug!("handling NAR info request");
    let hash: wire::StorePathHash = request.hash.try_into().unwrap();
    // we need to get a Nix client from the pool, it'll be later used to stream the NAR out of Nix
    let mut nix_client = nix_pool.get().await.unwrap();
    let store_path = nix_client.query_path_from_hash_part(hash).await.unwrap();

    match store_path {
        Some(store_path) => {
            let nar_info = nix_client.query_path_info(&store_path).await.unwrap();
            match nar_info {
                Some(nar_info) => {
                    // since we only want the NAR info not the actual NAR, we just send back the success immediately
                    nar_copy::StreamNarInfoResponse {
                        request_id: request.request_id,
                        r#type: Some(nar_copy::stream_nar_info_response::Type::Success(
                            nar_copy::stream_nar_info_response::Success {
                                nar_info: Some(
                                    wire::ValidPathInfo::new(store_path, nar_info.clone()).into(),
                                ),
                            },
                        )),
                    }
                }
                None => nar_copy::StreamNarInfoResponse {
                    request_id: request.request_id,
                    r#type: Some(nar_copy::stream_nar_info_response::Type::Error(
                        nar_copy::stream_nar_info_response::Error::NotFound.into(),
                    )),
                },
            }
        }
        None => nar_copy::StreamNarInfoResponse {
            request_id: request.request_id,
            r#type: Some(nar_copy::stream_nar_info_response::Type::Error(
                nar_copy::stream_nar_info_response::Error::NotFound.into(),
            )),
        },
    }
}

pub struct NarStream<S> {
    response: S,
    done: bool,
}

type DownloadNarStream =
    NarStream<tonic::Response<tonic::Streaming<nar_copy::DownloadNarResponse>>>;

impl DownloadNarStream {
    pub fn new(response: tonic::Response<tonic::Streaming<nar_copy::DownloadNarResponse>>) -> Self {
        NarStream {
            response,
            done: false,
        }
    }
}

impl Stream for DownloadNarStream {
    type Item = Bytes;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let mut this = self.as_mut();

        if this.done {
            return std::task::Poll::Ready(None);
        }

        let res = match std::pin::pin!(this.response.get_mut().message()).poll(cx) {
            std::task::Poll::Ready(message) => match message {
                Ok(Some(message)) => match message.nar_chunk {
                    Some(message) => std::task::Poll::Ready(Some(Bytes::from_owner(message.body))),
                    None => panic!("got None during streaming"),
                },
                Ok(None) => std::task::Poll::Ready(None),
                Err(err) => panic!("got error during streaming {:?}", err),
            },
            std::task::Poll::Pending => std::task::Poll::Pending,
        };

        match res {
            std::task::Poll::Ready(Some(message)) => std::task::Poll::Ready(Some(message)),
            std::task::Poll::Ready(None) => {
                this.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

struct NarRequestStreamRpc {
    tonic_client: NarCopyClient<InterceptedService<Channel, UuidInterceptor>>,
    pool: pubsub_nix::Pool,
}

#[tonic::async_trait]
impl reverse_rpc::StreamRpc<nar_copy::StreamNarRequest, nar_copy::StreamNarResponse>
    for NarRequestStreamRpc
{
    async fn rpc(
        &mut self,
        responses: ReceiverStream<nar_copy::StreamNarResponse>,
    ) -> Result<tonic::Response<tonic::codec::Streaming<nar_copy::StreamNarRequest>>, tonic::Status>
    {
        self.tonic_client.nar_requests(responses).await
    }

    async fn handle(&mut self, request: nar_copy::StreamNarRequest) -> nar_copy::StreamNarResponse {
        handle_nar_request(request, &mut self.tonic_client, &mut self.pool).await
    }
}
struct NarInfoRequestStreamRpc {
    tonic_client: NarCopyClient<InterceptedService<Channel, UuidInterceptor>>,
    pool: pubsub_nix::Pool,
}

#[tonic::async_trait]
impl reverse_rpc::StreamRpc<nar_copy::StreamNarInfoRequest, nar_copy::StreamNarInfoResponse>
    for NarInfoRequestStreamRpc
{
    async fn rpc(
        &mut self,
        responses: ReceiverStream<nar_copy::StreamNarInfoResponse>,
    ) -> Result<
        tonic::Response<tonic::codec::Streaming<nar_copy::StreamNarInfoRequest>>,
        tonic::Status,
    > {
        self.tonic_client.nar_info_requests(responses).await
    }

    async fn handle(
        &mut self,
        request: nar_copy::StreamNarInfoRequest,
    ) -> nar_copy::StreamNarInfoResponse {
        handle_nar_info_request(request, &mut self.tonic_client, &mut self.pool).await
    }
}

impl Client<Channel> {
    pub async fn new<S, N>(address: S, nix_socket: N, do_serve: bool) -> Result<Self, Error>
    where
        S: AsRef<str>,
        N: Into<PathBuf> + Send + 'static,
    {
        let interceptor = UuidInterceptor::new("x-client-uuid", uuid::Uuid::new_v4());
        let endpoint = Endpoint::from_str(address.as_ref())?.connect().await?;

        let tonic_client = nar_copy_client::NarCopyClient::with_interceptor(endpoint, interceptor);
        let nix_pool: pubsub_nix::Pool = pubsub_nix::Manager::builder(nix_socket)
            .max_size(16)
            .build()
            .unwrap();
        let job_set = JobSet::new();

        if do_serve {
            let tonic_client = tonic_client.clone();
            let nix_pool = nix_pool.clone();
            job_set
                .spawn(
                    "handle NAR requests",
                    async move {
                        reverse_rpc::await_requests(NarRequestStreamRpc {
                            pool: nix_pool,
                            tonic_client,
                        })
                        .await
                    },
                    async {},
                )
                .await;
        }

        if do_serve {
            let tonic_client = tonic_client.clone();
            let nix_pool = nix_pool.clone();
            job_set
                .spawn(
                    "handle NAR info requests",
                    async move {
                        reverse_rpc::await_requests(NarInfoRequestStreamRpc {
                            pool: nix_pool,
                            tonic_client,
                        })
                        .await
                    },
                    async {},
                )
                .await;
        }

        Ok(Client {
            tonic_client,
            job_set,
        })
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
    ) -> Result<Option<(wire::ValidPathInfo, DownloadNarStream)>, Error> {
        let nar_info = self.download_nar_info(hash).await?;

        match nar_info {
            Some(nar_info) => {
                let mut nar_buf = Vec::new();
                nar_buf.resize(nar_info.info.nar_size as usize, 0);

                let response = self
                    .tonic_client
                    .download_nar(tonic::Request::new(nar_copy::DownloadNarRequest {
                        hash: Into::<String>::into(&hash),
                    }))
                    .await
                    .into_option()?;
                match response {
                    Some(response) => {
                        let stream = NarStream::new(response);

                        Ok(Some((nar_info, stream)))
                    }
                    None => Ok(None),
                }
            }
            None => Ok(None),
        }
    }
}
