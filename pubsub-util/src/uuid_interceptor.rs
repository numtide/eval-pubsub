use tonic::{metadata::AsciiMetadataValue, service::Interceptor};
use uuid::Uuid;

#[derive(Clone)]
pub struct UuidInterceptor {
    header: &'static str,
    uuid: AsciiMetadataValue,
}

pub struct UuidFetcher {
    header: &'static str,
}

impl UuidFetcher {
    pub const fn new(header: &'static str) -> Self {
        Self { header }
    }

    pub fn from_request<T>(&self, request: &tonic::Request<T>) -> Option<Uuid> {
        request
            .metadata()
            .get(self.header)
            .and_then(|metadata_value| metadata_value.to_str().ok())
            .and_then(|metadata_value| Uuid::parse_str(metadata_value).ok())
    }

    pub fn header(&self) -> &'static str {
        self.header
    }
}

impl Interceptor for UuidInterceptor {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        request
            .metadata_mut()
            .insert(self.header, self.uuid.clone());

        Ok(request)
    }
}

impl UuidInterceptor {
    pub fn new(header: &'static str, uuid: Uuid) -> Self {
        Self {
            header,
            uuid: uuid
                .to_string()
                .parse()
                .expect("a uuid is valid ascii metadata"),
        }
    }
}
