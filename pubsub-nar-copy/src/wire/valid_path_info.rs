use nom::Parser as _;

use crate::wire::{NixDeserialize, NixSerialize, StorePath, UnkeyedValidPathInfo};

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
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        protocol_version: super::ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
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
