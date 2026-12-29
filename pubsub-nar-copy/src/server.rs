use futures::FutureExt;
use pubsub_nix::wire;
use pubsub_proto::pubsub::nar_copy::{self, NarInfo, nar_copy_server};
use pubsub_util::{job_set::JobSet, uuid_interceptor::UuidFetcher};
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use tokio::sync::{RwLock, SetOnce, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::reverse_rpc;

const UUID_FETCHER: UuidFetcher = UuidFetcher::new("x-client-uuid");

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("Nix daemon error {0}")]
    NixError(#[from] pubsub_nix::Error),
    #[error("during value conversion {0:}")]
    TryFrom(String),
}

impl From<Error> for tonic::Status {
    fn from(value: Error) -> Self {
        match value {
            Error::NixError(error) => tonic::Status::internal(error.to_string()),
            Error::TryFrom(error) => {
                tonic::Status::internal(format!("{} during value conversion", error))
            }
        }
    }
}

type NarRequestState = reverse_rpc::StateMap<
    Uuid,
    nar_copy::StreamNarRequest,
    nar_copy::StreamNarResponse,
    mpsc::Sender<nar_copy::NarChunk>,
>;
type NarInfoRequestState = reverse_rpc::StateMap<
    Uuid,
    nar_copy::StreamNarInfoRequest,
    nar_copy::StreamNarInfoResponse,
    (),
>;

pub struct NarCopyService {
    job_set: JobSet,
    nar_request_state: NarRequestState,
    nar_info_request_state: NarInfoRequestState,
}

impl<'a> NarCopyService {
    pub async fn new() -> Self {
        Self {
            job_set: JobSet::new(),
            nar_request_state: reverse_rpc::StateMap::new(),
            nar_info_request_state: reverse_rpc::StateMap::new(),
        }
    }

    // async fn download_nar(&self, hash: NarHash) -> Option<(NarInfo, NarStream)> {
    //     for (_client, channel) in self.connected_clients.read().await.iter() {
    //         let set_once = Arc::new(SetOnce::new());
    //         let (nar_chunk_tx, mut nar_chunk_rx) = mpsc::channel(1);

    //         self.pending_nar_uploads
    //             .write()
    //             .await
    //             .insert(0, (nar_chunk_tx, set_once.clone()));

    //         channel.send(nar_copy::StreamNarRequest {
    //             request_id: 0,
    //             hash: hash.to_plain(),
    //             nar_info_only: false,
    //         });

    //         let res = set_once.wait().await;

    //         match res {
    //             Ok(nar_info) => {
    //                 return Some((
    //                     nar_info.clone(),
    //                     NarStream::new(stream! {
    //                         while let Some(nar_chunk) = nar_chunk_rx.recv().await {
    //                             yield nar_chunk
    //                         }
    //                     }),
    //                 ));
    //             }
    //             Err(_) => {}
    //         }
    //     }

    //     return None;
    // }
}

async fn locate_nar_info<S, U>(
    nar_info_request_state: &NarInfoRequestState,
    requesting_client_id: Uuid,
    hash: S,
    client_ids: U,
) -> Option<(NarInfo, Uuid)>
where
    S: Into<String>,
    U: IntoIterator<Item = Uuid>,
    <U as IntoIterator>::IntoIter: ExactSizeIterator,
{
    let client_ids = client_ids.into_iter();
    let hash = hash.into();

    log::info!(
        "attempting to locate NAR info with hash {:?} in {} sources",
        hash,
        client_ids.len()
    );

    let locations = futures::future::join_all(client_ids.map(|client_id| {
        let hash = hash.clone();
        async move {
            if client_id == requesting_client_id {
                return None;
            }
            let response = nar_info_request_state
                .make_request(
                    client_id,
                    |request_id| nar_copy::StreamNarInfoRequest {
                        request_id,
                        hash: hash.clone(),
                    },
                    (),
                )
                .await;
            match response.r#type {
                Some(nar_copy::stream_nar_info_response::Type::Success(
                    nar_copy::stream_nar_info_response::Success { nar_info },
                )) => return nar_info,
                Some(nar_copy::stream_nar_info_response::Type::Error(_)) => return None,
                None => return None,
            }
        }
        .map(move |nar_info| nar_info.map(|nar_info| (nar_info, client_id)))
    }));

    locations
        .await
        .into_iter()
        .filter_map(|presence| presence)
        .nth(0)
        .map(|(nar_info, client_id)| {
            log::info!(
                "located NAR info with hash {:?} on client {}",
                hash.clone(),
                client_id
            );
            (nar_info, client_id)
        })
}

#[tonic::async_trait]
impl nar_copy_server::NarCopy for NarCopyService {
    async fn download_nar_info(
        &self,
        request: tonic::Request<nar_copy::DownloadNarInfoRequest>,
    ) -> std::result::Result<tonic::Response<nar_copy::DownloadNarInfoResponse>, tonic::Status>
    {
        let requesting_client_id = UUID_FETCHER
            .from_request(&request)
            .expect("remote address for client");
        let request = request.into_inner();
        let hash = request.hash;

        let clients = self.nar_info_request_state.get_clients().await;

        let client_id = locate_nar_info(
            &self.nar_info_request_state,
            requesting_client_id,
            &hash,
            clients,
        )
        .await;

        match client_id {
            Some((nar_info, _)) => Ok(tonic::Response::new(nar_copy::DownloadNarInfoResponse {
                nar_info: Some(nar_info),
            })),
            None => Err(tonic::Status::not_found(format!(
                "hash {:?} not found",
                hash
            ))),
        }
    }

    type DownloadNarStream = ReceiverStream<Result<nar_copy::DownloadNarResponse, tonic::Status>>;
    async fn download_nar(
        &self,
        request: tonic::Request<nar_copy::DownloadNarRequest>,
    ) -> std::result::Result<tonic::Response<Self::DownloadNarStream>, tonic::Status> {
        let requesting_client_id = UUID_FETCHER
            .from_request(&request)
            .expect("remote address for client");
        let request = request.into_inner();
        let hash = request.hash;

        let (tx, mut rx) = mpsc::channel(1);
        let (res_tx, res_rx) = mpsc::channel(1);

        let nar_request_state = self.nar_request_state.clone();
        let nar_info_request_state = self.nar_info_request_state.clone();

        self.job_set
            .spawn(
                "download nar",
                {
                    let res_tx = res_tx.clone();
                    async move {
                        let client_ids = nar_request_state.get_clients().await;
                        log::info!(
                            "attempting to locate NAR with hash {} from {} sources",
                            hash,
                            client_ids.len()
                        );

                        let client_id = locate_nar_info(
                            &nar_info_request_state,
                            requesting_client_id,
                            &hash,
                            client_ids,
                        )
                        .await;

                        if let Some((_nar_info, client_id)) = client_id {
                            let response = nar_request_state
                                .make_request(
                                    client_id,
                                    |request_id| nar_copy::StreamNarRequest {
                                        request_id,
                                        hash: hash.clone(),
                                    },
                                    tx.clone(),
                                )
                                .await;
                            match response.r#type {
                                Some(nar_copy::stream_nar_response::Type::Success(_)) => {
                                    log::info!(
                                        "located NAR with hash {:?} on client {}",
                                        hash,
                                        client_id
                                    );
                                    return;
                                }
                                Some(nar_copy::stream_nar_response::Type::Error(_)) => {}
                                None => {}
                            }
                        };

                        res_tx
                            .send(Err(tonic::Status::not_found("nar not found")))
                            .await
                            .unwrap();
                    }
                },
                async {},
            )
            .await;

        self.job_set
            .spawn(
                "dowload nar mapper",
                async move {
                    while let Some(nar_chunk) = rx.recv().await {
                        res_tx
                            .send(Ok(nar_copy::DownloadNarResponse {
                                nar_chunk: Some(nar_chunk),
                            }))
                            .await
                            .unwrap();
                    }
                },
                async {},
            )
            .await;

        Ok(tonic::Response::new(ReceiverStream::new(res_rx)))
    }

    async fn upload_nar(
        &self,
        request: tonic::Request<tonic::Streaming<nar_copy::UploadNarRequest>>,
    ) -> std::result::Result<tonic::Response<nar_copy::UploadNarResponse>, tonic::Status> {
        let client_uuid = UUID_FETCHER
            .from_request(&request)
            .expect("remote address for client");
        let mut request = request.into_inner();

        match request.message().await {
            Ok(Some(nar_copy::UploadNarRequest {
                request_id,
                nar_chunk: Some(nar_chunk),
            })) => {
                log::debug!(
                    "got valid NAR upload from {:?} for {}",
                    client_uuid,
                    request_id
                );
                let tx = self
                    .nar_request_state
                    .get_request_state(&client_uuid, request_id)
                    .await
                    .expect("valid request");

                tx.send(nar_chunk).await.unwrap();

                while let Ok(Some(nar_copy::UploadNarRequest {
                    request_id: subseq_req_id,
                    nar_chunk,
                })) = request.message().await
                {
                    assert_eq!(subseq_req_id, request_id);

                    tx.send(nar_chunk.expect("should be a NAR chunk in every request"))
                        .await
                        .unwrap();
                }

                Ok(tonic::Response::new(nar_copy::UploadNarResponse {}))
            }
            other => panic!("got upload nar request without a nar chunk {:?}", other),
        }
    }

    type NarRequestsStream = ReceiverStream<Result<nar_copy::StreamNarRequest, tonic::Status>>;
    async fn nar_requests(
        &self,
        request: tonic::Request<tonic::Streaming<nar_copy::StreamNarResponse>>,
    ) -> Result<tonic::Response<Self::NarRequestsStream>, tonic::Status> {
        let client_uuid = UUID_FETCHER
            .from_request(&request)
            .expect("remote address for client");

        let request_rx = reverse_rpc::State::new(self.nar_request_state.clone(), client_uuid).await;

        reverse_rpc::fun(
            self.nar_request_state.clone(),
            request,
            &self.job_set,
            client_uuid,
            request_rx,
        )
        .await
    }

    type NarInfoRequestsStream =
        ReceiverStream<Result<nar_copy::StreamNarInfoRequest, tonic::Status>>;
    async fn nar_info_requests(
        &self,
        request: tonic::Request<tonic::Streaming<nar_copy::StreamNarInfoResponse>>,
    ) -> Result<tonic::Response<Self::NarInfoRequestsStream>, tonic::Status> {
        let client_uuid = UUID_FETCHER
            .from_request(&request)
            .expect("remote address for client");

        let request_rx =
            reverse_rpc::State::new(self.nar_info_request_state.clone(), client_uuid).await;

        reverse_rpc::fun(
            self.nar_info_request_state.clone(),
            request,
            &self.job_set,
            client_uuid,
            request_rx,
        )
        .await
    }
}

impl reverse_rpc::HasRequestId for nar_copy::StreamNarRequest {
    fn get_request_id(&self) -> reverse_rpc::RequestId {
        self.request_id
    }
}

impl reverse_rpc::HasRequestId for nar_copy::StreamNarResponse {
    fn get_request_id(&self) -> reverse_rpc::RequestId {
        self.request_id
    }
}

impl reverse_rpc::HasRequestId for nar_copy::StreamNarInfoRequest {
    fn get_request_id(&self) -> reverse_rpc::RequestId {
        self.request_id
    }
}

impl reverse_rpc::HasRequestId for nar_copy::StreamNarInfoResponse {
    fn get_request_id(&self) -> reverse_rpc::RequestId {
        self.request_id
    }
}
