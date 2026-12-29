use nom::Parser as _;
use pubsub_proto::pubsub::nar_copy;

use crate::wire::{self, Error, NixDeserialize, NixSerialize, StorePath, UnkeyedValidPathInfo};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidPathInfo {
    pub path: StorePath,
    pub info: UnkeyedValidPathInfo,
}

impl ValidPathInfo {
    pub fn new(path: StorePath, info: UnkeyedValidPathInfo) -> Self {
        Self { path, info }
    }
}

impl<'a> NixDeserialize<'a> for ValidPathInfo {
    fn deserialize(
        protocol_version: super::ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Error<&'a [u8]>> {
        StorePath::deserialize(protocol_version)
            .and(UnkeyedValidPathInfo::deserialize(protocol_version))
            .map(|(path, info)| ValidPathInfo { path, info })
    }
}

impl NixSerialize for ValidPathInfo {
    fn serialize(&self, protocol_version: super::ProtocolVersion, bytes: &mut bytes::BytesMut) {
        self.path.serialize(protocol_version, bytes);
        self.info.serialize(protocol_version, bytes);
    }
}

impl From<ValidPathInfo> for nar_copy::NarInfo {
    fn from(value: ValidPathInfo) -> Self {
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

impl TryFrom<nar_copy::NarInfo> for ValidPathInfo {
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
