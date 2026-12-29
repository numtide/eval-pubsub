use std::{cmp::min, collections::HashSet, fmt, ops::DerefMut as _, path::PathBuf};

use ::deadpool::managed;
use bytes::Bytes;
use deadpool::managed::RecycleError;
use futures::{Stream, StreamExt};
use pubsub_util::measure_speed;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf},
    net::UnixStream,
};

use crate::{
    framed::{FramedNixReader, FramedNixWriter},
    wire::{Operation, StorePath, Trust, UnkeyedValidPathInfo},
};

pub mod flake;
pub mod framed;
pub mod wire;

const MAGIC_1: u64 = 0x6e697863;
const MAGIC_2: u64 = 0x6478696f;
const PROTOCOL_VERSION: wire::ProtocolVersion = wire::ProtocolVersion::from_parts(1, 35);
const STDERR_LAST: u64 = 0x616c7473;
const STDERR_ERROR: u64 = 0x63787470;
const STDERR_NEXT: u64 = 0x6f6c6d67;
const STDERR_READ: u64 = 0x64617461;
const STDERR_WRITE: u64 = 0x64617416;
const STDERR_START_ACTIVITY: u64 = 0x53545254;
const STDERR_STOP_ACTIVITY: u64 = 0x53544f50;
const STDERR_RESULT: u64 = 0x52534c54;

pub struct Manager {
    socket_path: PathBuf,
}

impl Manager {
    pub fn builder<S, W>(socket_path: S) -> managed::PoolBuilder<Manager, W>
    where
        S: Into<PathBuf>,
        W: From<managed::Object<Manager>>,
    {
        managed::Pool::builder(Manager {
            socket_path: socket_path.into(),
        })
    }
}

impl managed::Manager for Manager {
    type Type = NixClient<UnixStream>;
    type Error = Error;

    async fn create(&self) -> Result<NixClient<UnixStream>, Error> {
        let socket = UnixStream::connect(&self.socket_path).await?;
        let nix_client = NixClient::handshake(socket).await?;
        Ok(nix_client)
    }

    async fn recycle(
        &self,
        nix_client: &mut NixClient<UnixStream>,
        _: &managed::Metrics,
    ) -> managed::RecycleResult<Error> {
        if nix_client.nix_socket_r.read_buffer.len() != 0 {
            Err(RecycleError::Backend(Error::Recycle))
        } else {
            Ok(())
        }
    }
}

pub type Pool = managed::Pool<Manager>;

pub struct NarStream {
    client: managed::Object<Manager>,
    done: bool,
    deserializer: wire::NarDeserializer,
}

impl NarStream {
    pub fn new(client: managed::Object<Manager>) -> Self {
        Self {
            client,
            done: false,
            deserializer: wire::NarDeserializer::new(),
        }
    }
}

impl Stream for NarStream {
    type Item = Bytes;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.deref_mut();
        let client = this.client.as_mut();

        if this.done {
            return std::task::Poll::Ready(None);
        }

        match std::pin::pin!(
            client
                .nix_socket_r
                .reader
                .read_buf(&mut client.nix_socket_r.read_buffer)
        )
        .poll(cx)
        {
            std::task::Poll::Ready(_) => {
                match this.deserializer.parse(&client.nix_socket_r.read_buffer) {
                    Ok((input, done)) => {
                        this.done = done;

                        let read_bytes = client
                            .nix_socket_r
                            .read_buffer
                            .split_to(client.nix_socket_r.read_buffer.len() - input.len());
                        if read_bytes.is_empty() {
                            self.poll_next(cx)
                        } else {
                            std::task::Poll::Ready(Some(read_bytes.freeze()))
                        }
                    }
                    Err(nom::Err::Incomplete(_)) => unreachable!(),
                    Err(nom::Err::Error(err)) => {
                        panic!("got error during streaming {:?}", err);
                    }
                    Err(nom::Err::Failure(err)) => {
                        panic!("got error during streaming {:?}", err)
                    }
                }
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("IO error {0:?}")]
    Io(#[from] std::io::Error),
    #[error("invalid protocol version {major}.{minor}")]
    InvalidProtocolVersion { major: u8, minor: u8 },
    #[error("invalid trust {trust}")]
    InvalidTrust { trust: u64 },
    #[error("framing error {0:?}")]
    Framed(#[from] framed::Error),
    #[error("daemon error {0:?}")]
    Daemon(wire::NixError),
    #[error("unsupported deprecated Read or Write log from the Nix daemon")]
    LogReadWrite(),
    #[error("unknown log type with ID {0}")]
    UnknownLog(u64),
    #[error("unread data during recycle")]
    Recycle,
}

pub struct NixClient<RW> {
    protocol_version: wire::ProtocolVersion,
    daemon_nix_version: String,
    trust: Trust,
    nix_socket_r: FramedNixReader<ReadHalf<RW>>,
    nix_socket_w: FramedNixWriter<WriteHalf<RW>>,
}

impl<RW> fmt::Debug for NixClient<RW> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NixClient")
            .field(
                "protocol_version",
                &format!(
                    "{:?} => {}",
                    &self.protocol_version,
                    &self.protocol_version.to_string()
                ),
            )
            .field("daemon_nix_version", &self.daemon_nix_version)
            .field("trust", &self.trust)
            .field("nix_socket_r", &"?")
            .field("nix_socket_w", &"?")
            .finish()
    }
}

impl NixClient<UnixStream> {
    pub fn default_path() -> PathBuf {
        PathBuf::from("/nix/var/nix/daemon-socket/socket")
    }

    pub async fn connect_unix_default() -> Result<UnixStream, Error> {
        let socket = Self::default_path();
        UnixStream::connect(socket).await.map_err(Into::into)
    }
}

impl<RW> NixClient<RW>
where
    RW: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub async fn handshake(mut nix_socket: RW) -> Result<Self, Error> {
        nix_socket.write_u64_le(MAGIC_1).await?;
        nix_socket.flush().await?;

        let magic = nix_socket.read_u64_le().await?;
        assert_eq!(magic, MAGIC_2);

        let daemon_protocol_version = nix_socket.read_u64_le().await?;
        let daemon_protocol_version = daemon_protocol_version
            .try_into()
            .map_err(|(major, minor)| Error::InvalidProtocolVersion { major, minor })?;

        nix_socket.write_u64_le(PROTOCOL_VERSION.into()).await?;
        nix_socket.flush().await?;

        let protocol_version = min(daemon_protocol_version, PROTOCOL_VERSION);

        // send cpu
        nix_socket.write_u64_le(0).await?;
        // reserve space
        nix_socket.write_u64_le(0).await?;
        nix_socket.flush().await?;

        let (nix_socket_r, nix_socket_w) = tokio::io::split(nix_socket);
        let mut nix_socket_r = FramedNixReader::new(nix_socket_r);
        let nix_socket_w = FramedNixWriter::new(nix_socket_w);

        let daemon_nix_version = nix_socket_r.nom_read::<String>(protocol_version).await?;

        let trust = nix_socket_r
            .get_u64_le()
            .await?
            .try_into()
            .map_err(|trust| Error::InvalidTrust { trust })?;

        let mut this = Self {
            protocol_version,
            daemon_nix_version,
            trust,
            nix_socket_r,
            nix_socket_w,
        };

        this.flush_logs().await?;

        log::debug!(
            "handshake concluded with protocol version {} and trust {:?}",
            protocol_version,
            trust
        );

        Ok(this)
    }

    async fn flush_logs(&mut self) -> Result<(), Error> {
        while self.read_log().await? {}

        Ok(())
    }

    async fn flush(&mut self) -> Result<(), Error> {
        self.nix_socket_w.flush().await?;
        self.flush_logs().await?;

        Ok(())
    }

    async fn read_log(&mut self) -> Result<bool, Error> {
        let r#type = self.nix_socket_r.get_u64_le().await?;

        match r#type {
            STDERR_LAST => Ok(false),
            STDERR_ERROR => Err(Error::Daemon(
                self.nix_socket_r.nom_read(self.protocol_version).await?,
            )),
            STDERR_NEXT => {
                let msg: String = self.nix_socket_r.nom_read(self.protocol_version).await?;
                log::info!("nix says: {}", msg);
                Ok(true)
            }
            STDERR_READ => Err(Error::LogReadWrite()),
            STDERR_WRITE => Err(Error::LogReadWrite()),
            STDERR_START_ACTIVITY => {
                todo!("STDERR_START_ACTIVITY isn't supported yet");
            }
            STDERR_STOP_ACTIVITY => {
                todo!("STDERR_STOP_ACTIVITY isn't supported yet");
            }
            STDERR_RESULT => {
                todo!("STDERR_RESULT isn't supported yet");
            }
            _ => Err(Error::UnknownLog(r#type)),
        }
    }

    async fn write_operation(&mut self, operation: &wire::Operation) -> Result<(), Error> {
        log::trace!("sending operation {operation:?}");
        self.nix_socket_w
            .write(self.protocol_version, operation)
            .await?;

        Ok(())
    }

    pub async fn query_path_info(
        &mut self,
        store_path: &StorePath,
    ) -> Result<Option<UnkeyedValidPathInfo>, Error> {
        self.write_operation(&Operation::QueryPathInfo).await?;

        self.nix_socket_w
            .write(self.protocol_version, store_path)
            .await?;

        self.flush().await?;

        let success = self.nix_socket_r.get_u64_le().await?;
        let success: bool = success > 0;

        if success {
            let path_info: UnkeyedValidPathInfo =
                self.nix_socket_r.nom_read(self.protocol_version).await?;
            Ok(Some(path_info))
        } else {
            Ok(None)
        }
    }

    pub async fn add_to_store_nar<S>(
        &mut self,
        info: &wire::ValidPathInfo,
        repair: bool,
        dont_check_sigs: bool,
        mut nar: S,
    ) -> Result<(), Error>
    where
        S: Stream<Item = Bytes> + Unpin,
    {
        if self.protocol_version < wire::ProtocolVersion::from_parts(1, 23) {
            panic!("protocol version < 1.23 isn't supported for \"add_to_store_nar\"")
        }

        self.write_operation(&Operation::AddToStoreNar).await?;

        self.nix_socket_w.write(self.protocol_version, info).await?;

        self.nix_socket_w
            .write(self.protocol_version, &repair)
            .await?;

        self.nix_socket_w
            .write(self.protocol_version, &dont_check_sigs)
            .await?;

        let (size, speed, _) = measure_speed::<_, _, Error>(async {
            let mut total = 0;
            while let Some(chunk) = nar.next().await {
                total += chunk.len();
                match self
                    .nix_socket_w
                    .write(
                        self.protocol_version,
                        &wire::bytes::Unpadded(chunk.as_ref()),
                    )
                    .await
                {
                    Ok(ok) => Ok(ok),
                    Err(err) => {
                        self.flush_logs().await?;
                        Err(err)
                    }
                }?
            }
            // end of stream
            self.nix_socket_w
                .write(self.protocol_version, &0u64)
                .await?;
            Ok((total, ()))
        })
        .await?;

        log::debug!(
            "wrote {} ({:.2}) to Nix at {:.2} MiB/s",
            info.path,
            size,
            speed
        );

        self.flush().await?;

        Ok(())
    }

    pub async fn query_path_from_hash_part(
        &mut self,
        hash: wire::StorePathHash,
    ) -> Result<Option<StorePath>, Error> {
        self.write_operation(&Operation::QueryPathFromHashPart)
            .await?;

        self.nix_socket_w
            .write(self.protocol_version, &hash)
            .await?;

        self.flush().await?;

        let opt_store_path: wire::OptStorePath =
            self.nix_socket_r.nom_read(self.protocol_version).await?;

        match opt_store_path {
            wire::OptStorePath::StorePath(store_path) => Ok(Some(store_path)),
            wire::OptStorePath::Nothing => Ok(None),
        }
    }

    pub async fn get_closure(
        &mut self,
        store_path: &wire::StorePath,
    ) -> Result<Option<HashSet<wire::StorePath>>, Error>
    where
        RW: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let mut stack = vec![store_path.clone()];
        let mut closure = HashSet::from_iter(stack.clone().into_iter());

        while let Some(item) = stack.pop() {
            let path_info = self.query_path_info(&item).await?;

            match path_info {
                Some(path_info) => {
                    for reference in path_info.references {
                        if !closure.contains(&reference) {
                            stack.push(reference.clone());
                            closure.insert(reference);
                        }
                    }
                }
                None => return Ok(None),
            }
        }

        Ok(Some(closure))
    }
}

impl NixClient<()> {
    pub async fn nar_from_path(
        mut this_obj: managed::Object<Manager>,
        store_path: &StorePath,
    ) -> Result<NarStream, Error> {
        let this = this_obj.as_mut();
        this.write_operation(&Operation::NarFromPath).await?;

        this.nix_socket_w
            .write(this.protocol_version, store_path)
            .await?;

        this.flush().await?;

        Ok(NarStream::new(this_obj))
    }
}

#[cfg(test)]
mod tests {
    use pubsub_util::init_logger;

    use crate::Manager;

    use super::*;

    #[tokio::test]
    async fn handshake() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logger();
        let nix_socket = NixClient::connect_unix_default().await?;
        let nix_client = NixClient::handshake(nix_socket).await?;

        println!("nix_client: {:?}", nix_client);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_closure() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logger();
        let nix_socket = NixClient::connect_unix_default().await?;
        let mut nix_client = NixClient::handshake(nix_socket).await?;

        let store_path = StorePath::try_from(
            "/nix/store/7fppvgqxs3zxhvrpqnmwydn70bzgbnnx-rustc-wrapper-1.95.0",
        )?;

        let closure = nix_client.get_closure(&store_path).await?;
        match closure {
            Some(closure) => {
                for item in closure {
                    println!("- {}", item);
                }
            }
            None => panic!("failed to get closure"),
        }

        Ok(())
    }

    #[tokio::test]
    async fn get_nar() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logger();
        let pool: Pool = Manager::builder(NixClient::default_path())
            .max_size(16)
            .build()
            .unwrap();
        let store_path = StorePath::try_from(
            "/nix/store/7fppvgqxs3zxhvrpqnmwydn70bzgbnnx-rustc-wrapper-1.95.0",
        )?;

        let path_info = pool
            .get()
            .await
            .unwrap()
            .query_path_info(&store_path)
            .await?;
        match path_info {
            Some(path_info) => {
                assert_eq!(pool.status().max_size, 16);
                assert_eq!(pool.status().size, 1);
                assert_eq!(pool.status().available, 1);
                assert_eq!(pool.status().waiting, 0);

                let nar = NixClient::nar_from_path(pool.get().await.unwrap(), &store_path).await?;

                let valid_path_info = wire::ValidPathInfo::new(store_path.clone(), path_info);

                log::debug!("pool status: {:?}", pool.status());

                assert_eq!(pool.status().max_size, 16);
                assert_eq!(pool.status().size, 1);
                assert_eq!(pool.status().available, 0);
                assert_eq!(pool.status().waiting, 0);

                pool.get()
                    .await
                    .unwrap()
                    .add_to_store_nar(&valid_path_info, true, false, nar)
                    .await?;

                assert_eq!(pool.status().max_size, 16);
                assert_eq!(pool.status().size, 2);
                assert_eq!(pool.status().available, 2);
                assert_eq!(pool.status().waiting, 0);
            }
            None => panic!("couldn't fetch path_info"),
        }

        let queried_path = pool
            .get()
            .await
            .unwrap()
            .query_path_from_hash_part(
                wire::StorePathHash::try_from("7fppvgqxs3zxhvrpqnmwydn70bzgbnnx").unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(queried_path.as_ref(), Some(&store_path));
        log::info!("resolved {:?}", queried_path);

        let queried_path = pool
            .get()
            .await
            .unwrap()
            .query_path_from_hash_part(
                wire::StorePathHash::try_from("7fppvgqxs3zxhvrpqnmwydn70bzgbnnx").unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(queried_path.as_ref(), Some(&store_path));

        Ok(())
    }
}
