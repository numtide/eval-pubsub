use async_stream::stream;
use futures::{Stream, StreamExt as _};
use pubsub_proto::pubsub::nar_copy::{self, NarInfo, nar_copy_server};
use pubsub_util::job_set::JobSet;
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
};
use tokio::sync::{RwLock, SetOnce, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    nar_source::NarSource,
    nix_client::{self},
    wire::{self, NarHash},
};

impl From<wire::ValidPathInfo> for nar_copy::NarInfo {
    fn from(value: wire::ValidPathInfo) -> Self {
        nar_copy::NarInfo {
            store_path: (&value.path).into(),
            nar_hash: value.info.nar_hash.to_plain(),
            nar_size: value.info.nar_size,
            reference: value
                .info
                .references
                .iter()
                .map(|store_path| store_path.into())
                .collect(),
            deriver: value.info.deriver.into(),
            signature: match value.info.signatures {
                Some(signatures) => signatures
                    .iter()
                    .map(|signature| signature.into())
                    .collect(),
                None => Vec::new(),
            },
            ca: value.info.ca,
        }
    }
}

impl TryFrom<nar_copy::NarInfo> for wire::ValidPathInfo {
    type Error = String;

    fn try_from(value: nar_copy::NarInfo) -> Result<Self, Self::Error> {
        Ok(Self {
            path: value.store_path.try_into().map_err(|e| format!("{}", e))?,
            info: wire::UnkeyedValidPathInfo {
                deriver: match value.deriver {
                    Some(deriver) => deriver.try_into().map_err(|e| format!("{}", e))?,
                    None => wire::OptStorePath::Nothing,
                },
                nar_hash: value.nar_hash.try_into().map_err(|e| format!("{}", e))?,
                references: value
                    .reference
                    .into_iter()
                    .map(TryInto::try_into)
                    .collect::<Result<_, _>>()
                    .map_err(|e| format!("{}", e))?,
                registration_time: 0.into(),
                nar_size: value.nar_size,
                ultimate: Some(false),
                signatures: if value.signature.is_empty() {
                    None
                } else {
                    Some(
                        value
                            .signature
                            .into_iter()
                            .map(TryInto::try_into)
                            .collect::<Result<_, _>>()?,
                    )
                },
                ca: value.ca,
            },
        })
    }
}

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("Nix daemon error {0}")]
    NixError(#[from] nix_client::Error),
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

type NarStream = Pin<Box<dyn Stream<Item = nar_copy::NarChunk> + Send + Sync>>;
type RequestId = u64;

pub struct NarCopyService {
    job_set: JobSet,
    nar_sources: Vec<Box<dyn NarSource + Send + Sync>>,
    request_counter: RequestId,
    pending_nar_uploads: Arc<RwLock<HashSet<RequestId>>>,
    running_nar_uploads: Arc<RwLock<HashMap<RequestId, NarStream>>>,
    nar_uploads:
        Arc<RwLock<HashMap<u64, SetOnce<(Option<NarStream>, nar_copy::StreamNarResponse)>>>>,
    connected_clients: Arc<RwLock<HashMap<SocketAddr, mpsc::Sender<nar_copy::StreamNarRequest>>>>,
}

impl NarCopyService {
    pub async fn new<I>(nar_sources: I) -> Self
    where
        I: IntoIterator<Item = Box<dyn NarSource + Send + Sync>>,
    {
        Self {
            job_set: JobSet::new(),
            nar_sources: nar_sources.into_iter().collect(),
            request_counter: 0u64,
            nar_uploads: Arc::new(RwLock::new(HashMap::new())),
            connected_clients: Arc::new(RwLock::new(HashMap::new())),
            pending_nar_uploads: Arc::new(RwLock::new(HashSet::new())),
            running_nar_uploads: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    async fn download_nar(&self, hash: NarHash) -> Option<(NarInfo, NarStream)> {
        for (client, channel) in self.connected_clients.read().await.iter() {
            let set_once = SetOnce::new();

            self.nar_uploads.write().await.insert(0, set_once);

            channel.send(nar_copy::StreamNarRequest {
                request_id: 0,
                hash: hash.to_plain(),
                nar_info_only: false,
            });

            let set_once = self.nar_uploads.write().await.remove(&0).expect("cell");
            let _ = set_once.wait().await;
            let (nar, mut result) = set_once.into_inner().unwrap();

            match result.r#type.as_mut().expect("response type") {
                nar_copy::stream_nar_response::Type::Error(error) => return None,
                nar_copy::stream_nar_response::Type::Success(success) => {
                    return Some((success.nar_info.take().unwrap(), nar.expect("nar")));
                }
            }
        }

        return None;
    }
}

#[tonic::async_trait]
impl nar_copy_server::NarCopy for NarCopyService {
    async fn download_nar_info(
        &self,
        request: tonic::Request<nar_copy::DownloadNarInfoRequest>,
    ) -> std::result::Result<tonic::Response<nar_copy::DownloadNarInfoResponse>, tonic::Status>
    {
        let request = request.into_inner();
        let hash: wire::StorePathHash = request.hash.try_into().expect("valid hash");

        let into_tonic_result = |r: Result<Option<NarInfo>, Error>| {
            r.map_err(|err| err.into()).and_then(|ok| match ok {
                Some(nar_info) => Ok(tonic::Response::new(nar_copy::DownloadNarInfoResponse {
                    nar_info: Some(nar_info.into()),
                })),
                None => Err(tonic::Status::not_found(format!(
                    "hash {:?} not found",
                    hash
                ))),
            })
        };

        for nar_source in &self.nar_sources {
            if let Some(nar_info) = nar_source.download_nar_info(hash).await? {
                return into_tonic_result(Ok(Some(nar_info)));
            }
        }

        into_tonic_result(Ok(None))
    }

    type DownloadNarStream = ReceiverStream<Result<nar_copy::DownloadNarResponse, tonic::Status>>;
    async fn download_nar(
        &self,
        request: tonic::Request<nar_copy::DownloadNarRequest>,
    ) -> std::result::Result<tonic::Response<Self::DownloadNarStream>, tonic::Status> {
        let request = request.into_inner();
        let hash: wire::StorePathHash = request.hash.try_into().expect("valid hash");
        let chunk_size: u64 = request.chunk_size;

        let mut stream = None;
        for nar_source in &self.nar_sources {
            stream = nar_source.download_nar(hash, chunk_size).await?;
            if stream.is_some() {
                break;
            }
        }

        match stream {
            Some(mut stream) => {
                let (tx, rx) = mpsc::channel(1);

                self.job_set
                    .spawn(
                        "download_nar",
                        async move {
                            while let Some(nar_chunk) = stream.next().await {
                                tx.send(Ok(nar_copy::DownloadNarResponse {
                                    nar_chunk: Some(nar_chunk),
                                }))
                                .await
                                .expect("successful send over the mpsc");
                            }
                        },
                        async {},
                    )
                    .await;

                Ok(tonic::Response::new(ReceiverStream::new(rx)))
            }
            None => todo!(),
        }
    }

    async fn upload_nar(
        &self,
        request: tonic::Request<tonic::Streaming<nar_copy::UploadNarRequest>>,
    ) -> std::result::Result<tonic::Response<nar_copy::UploadNarResponse>, tonic::Status> {
        let mut request = request.into_inner();

        match request.message().await {
            Ok(Some(nar_copy::UploadNarRequest {
                request_id,
                nar_chunk: Some(nar_chunk),
            })) => {
                if self
                    .pending_nar_uploads
                    .write()
                    .await
                    .take(&request_id)
                    .is_some()
                {
                    let s = stream! {
                        yield nar_chunk;
                        while let Ok(Some(nar_copy::UploadNarRequest {
                            request_id,
                            nar_chunk,
                        })) = request.message().await {
                            if let Some(nar_chunk) = nar_chunk {
                                yield nar_chunk
                            }
                        }
                    };

                    self.running_nar_uploads
                        .write()
                        .await
                        .insert(request_id, Box::pin(s));

                    Ok(tonic::Response::new(nar_copy::UploadNarResponse {}))
                } else {
                    Err(tonic::Status::failed_precondition(
                        "no pending nar upload request with this request_id",
                    ))
                }
            }
            other => panic!("got upload nar request without a nar chunk {:?}", other),
        }
    }

    type NarRequestsStream = ReceiverStream<Result<nar_copy::StreamNarRequest, tonic::Status>>;
    async fn nar_requests(
        &self,
        request: tonic::Request<tonic::Streaming<nar_copy::StreamNarResponse>>,
    ) -> Result<tonic::Response<Self::NarRequestsStream>, tonic::Status> {
        let local_addr = request.local_addr().expect("local address for client");
        let pending_nar_uploads = self.pending_nar_uploads.clone();
        let running_nar_uploads = self.running_nar_uploads.clone();
        let nar_uploads = self.nar_uploads.clone();

        let (tx_1, mut rx_1) = mpsc::channel(1);
        let (tx_2, rx_2) = mpsc::channel(1);

        self.connected_clients
            .write()
            .await
            .insert(local_addr, tx_1);

        self.job_set.spawn(
            "stream nar responses",
            async move {
                let mut request = request.into_inner();
                while let Some(response) = request.message().await.unwrap() {
                    let nar_stream = running_nar_uploads
                        .write()
                        .await
                        .remove(&response.request_id);

                    if nar_stream.is_some() {
                        pending_nar_uploads
                            .write()
                            .await
                            .remove(&response.request_id);
                    }

                    if let Some(set_once) = nar_uploads.read().await.get(&response.request_id) {
                        set_once.set((nar_stream, response));
                    }
                }
            },
            async {},
        );

        self.job_set.spawn(
            "submit nar requests",
            async move {
                while let Some(stream_nar_request) = rx_1.recv().await {
                    // tx_2.send(Ok(nar_copy::StreamNarResponse {
                    //     request_id,
                    //     r#type: Some(nar_copy::stream_nar_response::Type::Success(
                    //         nar_copy::stream_nar_response::Success { nar_info: todo!() },
                    //     )),
                    // }))
                    // .await
                    // .unwrap()
                    tx_2.send(Ok(stream_nar_request)).await.unwrap()
                }
            },
            async {},
        );

        Ok(tonic::Response::new(ReceiverStream::new(rx_2)))
        // self.upload_nar(request)
    }
}
