use std::{collections::HashMap, fmt::Debug, hash::Hash, sync::Arc};

use pubsub_nix::wire;
use pubsub_proto::pubsub::nar_copy;
use pubsub_util::job_set::JobSet;
use tokio::sync::{RwLock, RwLockReadGuard, SetOnce, mpsc};
use tokio_stream::wrappers::ReceiverStream;

pub type RequestId = u64;

#[derive(Clone)]
pub struct StateMap<ClientId, Request, Response, RequestState>(
    Arc<RwLock<HashMap<ClientId, Arc<RwLock<State<Request, Response, RequestState>>>>>>,
);

impl<ClientId, Request, Response, RequestState>
    StateMap<ClientId, Request, Response, RequestState>
{
    pub fn new() -> Self {
        StateMap(Arc::new(RwLock::new(HashMap::new())))
    }

    pub async fn get_client(
        &self,
        client_id: &ClientId,
    ) -> Option<Arc<RwLock<State<Request, Response, RequestState>>>>
    where
        ClientId: Eq + Hash,
    {
        self.0.read().await.get(client_id).map(ToOwned::to_owned)
    }

    pub async fn remove_client(
        &self,
        client_id: &ClientId,
    ) -> Option<Arc<RwLock<State<Request, Response, RequestState>>>>
    where
        ClientId: Eq + Hash,
    {
        self.0.write().await.remove(client_id)
    }

    pub async fn get_request_state(
        &self,
        client_id: &ClientId,
        request_id: RequestId,
    ) -> Option<RequestState>
    where
        ClientId: Eq + Hash,
        RequestState: Clone,
    {
        let state_map = self.0.read().await;
        match state_map.get(client_id) {
            Some(state) => {
                let state = state.read().await;
                let requests = state.requests.read().await;
                match requests.get(&request_id) {
                    Some(request_state) => Some(request_state.0.clone()),
                    None => None,
                }
            }
            None => None,
        }
    }

    pub async fn get_clients(&self) -> Vec<ClientId>
    where
        ClientId: Copy,
    {
        let state = self.0.read().await;

        state.keys().map(|cid| *cid).collect()
    }

    pub async fn make_request<F>(
        &self,
        client_id: ClientId,
        request: F,
        request_state: RequestState,
    ) -> Response
    where
        ClientId: Hash + Eq,
        F: Fn(RequestId) -> Request,
    {
        match self.get_client(&client_id).await {
            Some(client) => {
                let (request_id, set_once, requests_channel) = {
                    let mut client = client.write().await;
                    let request_id = client.request_counter;
                    let set_once = Arc::new(SetOnce::new());
                    client.request_counter += 1;

                    client
                        .requests
                        .write()
                        .await
                        .insert(request_id, (request_state, set_once.clone()));

                    (request_id, set_once, client.requests_channel.clone())
                };

                requests_channel.send(request(request_id)).await.unwrap();

                set_once.wait().await;

                {
                    let client = client.read().await;
                    client.requests.write().await.remove(&request_id);
                }

                Arc::into_inner(set_once)
                    .expect("cell")
                    .into_inner()
                    .expect("cell")
            }
            None => todo!(),
        }
    }
}

pub struct State<Request, Response, RequestState> {
    request_counter: RequestId,
    requests_channel: mpsc::Sender<Request>,
    requests: Arc<RwLock<HashMap<RequestId, (RequestState, Arc<SetOnce<Response>>)>>>,
}

pub trait HasRequestId {
    fn get_request_id(&self) -> RequestId;
}

impl<Request, Response, Stream> State<Request, Response, Stream> {
    pub async fn new<ClientId>(
        state_map: StateMap<ClientId, Request, Response, Stream>,
        client_id: ClientId,
    ) -> mpsc::Receiver<Request>
    where
        ClientId: Hash + Eq,
    {
        let (request_tx, request_rx) = mpsc::channel(1);

        state_map.0.write().await.insert(
            client_id,
            Arc::new(RwLock::new(Self {
                request_counter: 0,
                requests_channel: request_tx,
                requests: Arc::new(RwLock::new(HashMap::new())),
            })),
        );

        request_rx
    }
}

pub async fn fun<ClientId, Request, Response, Stream>(
    state_map: StateMap<ClientId, Request, Response, Stream>,
    responses: tonic::Request<tonic::Streaming<Response>>,
    job_set: &JobSet,
    client_id: ClientId,
    mut request_rx: mpsc::Receiver<Request>,
) -> Result<tonic::Response<ReceiverStream<Result<Request, tonic::Status>>>, tonic::Status>
where
    Request: HasRequestId + Send + Sync + 'static,
    Response: HasRequestId + Debug + Send + Sync + 'static,
    Stream: Debug + Send + Sync + 'static,
    ClientId: Hash + Eq + Send + Sync + 'static + Debug,
{
    log::info!("establishing reverse RPC stream for {:?}", client_id);

    let state = state_map
        .get_client(&client_id)
        .await
        .expect("client state");

    job_set
        .spawn(
            "stream nar responses",
            async move {
                let mut responses = responses.into_inner();
                // TODO discarding errors here...
                while let Ok(Some(response)) = responses.message().await {
                    log::trace!("got response");
                    let state = state.read().await;
                    log::trace!("lock 1");
                    let requests = state.requests.read().await;
                    log::trace!("lock 2");
                    let respond = requests.get(&response.get_request_id());
                    log::trace!("locked everything");

                    match respond {
                        Some((_, set_once)) => set_once.set(response).unwrap(),
                        None => todo!(),
                    }
                }

                log::info!("{:?} disconnected", client_id);

                state_map.remove_client(&client_id).await;
            },
            async {},
        )
        .await;

    let (request_res_tx, request_res_rx) = mpsc::channel(1);

    job_set
        .spawn(
            "submit nar requests",
            async move {
                while let Some(request) = request_rx.recv().await {
                    log::trace!("passing on request");
                    request_res_tx.send(Ok(request)).await.unwrap()
                }
            },
            async {},
        )
        .await;

    log::info!("established reverse RPC stream");

    Ok(tonic::Response::new(ReceiverStream::new(request_res_rx)))
}

#[tonic::async_trait]
pub trait StreamRpc<Request, Response> {
    async fn rpc(
        &mut self,
        responses: ReceiverStream<Response>,
    ) -> Result<tonic::Response<tonic::codec::Streaming<Request>>, tonic::Status>;

    async fn handle(&mut self, request: Request) -> Response;
}

pub async fn await_requests<Request, Response, Rpc>(mut rpc: Rpc)
where
    Rpc: StreamRpc<Request, Response>,
{
    let (response_tx, response_rx) = mpsc::channel(1);
    let requests = rpc.rpc(ReceiverStream::new(response_rx)).await.unwrap();
    let mut requests = requests.into_inner();

    while let Some(request) = requests.message().await.unwrap() {
        log::info!("<await_requests> got request");
        let response = rpc.handle(request).await;

        log::info!("<await_requests> sending request");
        response_tx.send(response).await.unwrap()
    }
}
