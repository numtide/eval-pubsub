use bytes::BufMut;
use bytes::BytesMut;
use nom::IResult;
use nom::Parser as _;
use nom::error::dbg_dmp;

use crate::wire;
use crate::wire::NarHash;
use crate::wire::NixDeserialize;
use crate::wire::NixSerialize;
use crate::wire::OptStorePath;
use crate::wire::ProtocolVersion;
use crate::wire::Signature;
use crate::wire::StorePath;
use crate::wire::Time;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnkeyedValidPathInfo {
    pub deriver: OptStorePath,
    pub nar_hash: NarHash,
    pub references: Vec<StorePath>,
    pub registration_time: Time,
    pub nar_size: u64,
    pub ultimate: Option<bool>,
    pub signatures: Option<Vec<Signature>>,
    pub ca: Option<String>,
}

impl<'a> NixDeserialize<'a> for UnkeyedValidPathInfo {
    type Error = nom::error::Error<&'a [u8]>;

    fn deserialize(
        protocol_version: ProtocolVersion,
    ) -> impl nom::Parser<&'a [u8], Output = Self, Error = Self::Error> {
        let proto = protocol_version >= ProtocolVersion::from_parts(1, 16);

        move |input| {
            let (
                input,
                (
                    deriver,
                    nar_hash,
                    references,
                    registration_time,
                    nar_size,
                    ultimate,
                    signatures,
                    ca,
                ),
            ) = (
                OptStorePath::deserialize(protocol_version),
                NarHash::deserialize(protocol_version),
                nom::multi::length_count(
                    nom::number::streaming::le_u64,
                    StorePath::deserialize(protocol_version),
                ),
                Time::deserialize(protocol_version),
                u64::deserialize(protocol_version),
                nom::combinator::cond(proto, bool::deserialize(protocol_version)),
                nom::combinator::cond(
                    proto,
                    nom::multi::length_count(
                        nom::number::streaming::le_u64,
                        Signature::deserialize(protocol_version),
                    ),
                ),
                nom::combinator::cond(proto, String::deserialize(protocol_version)),
            )
                .parse(input)?;

            Ok((
                input,
                Self {
                    deriver,
                    nar_hash,
                    references,
                    registration_time,
                    nar_size,
                    ultimate,
                    signatures,
                    ca,
                },
            ))
        }
    }
}

impl NixSerialize for UnkeyedValidPathInfo {
    fn serialize(&self, protocol_version: ProtocolVersion, bytes: &mut BytesMut) {
        self.deriver.serialize(protocol_version, bytes);
        self.nar_hash.serialize(protocol_version, bytes);
        bytes.put_u64_le(self.references.len() as u64);
        self.references
            .iter()
            .for_each(|reference| reference.serialize(protocol_version, bytes));
        self.registration_time.serialize(protocol_version, bytes);
        self.nar_size.serialize(protocol_version, bytes);
        if protocol_version >= ProtocolVersion::from_parts(1, 16) {
            self.ultimate
                .expect("valid ultimate")
                .serialize(protocol_version, bytes);

            match &self.signatures {
                Some(signatures) => {
                    bytes.put_u64_le(signatures.len() as u64);
                    signatures
                        .iter()
                        .for_each(|signature| signature.serialize(protocol_version, bytes))
                }
                None => bytes.put_u64_le(0),
            }
            match &self.ca {
                Some(ca) => ca.serialize(protocol_version, bytes),
                None => bytes.put_u64_le(0),
            }
        }
    }
}
