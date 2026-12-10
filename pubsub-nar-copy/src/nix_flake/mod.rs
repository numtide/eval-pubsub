use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::{io::Write, process::Stdio};

use std::process::Command;

use serde::Deserialize;

use crate::wire::{NarHash, StorePath};

#[derive(thiserror::Error, Debug)]
pub enum FlakeError {
    #[error("serde error {error}")]
    SerdeError {
        #[from]
        error: serde_json::Error,
    },
    #[error("failed to deserialize store path due to {error}")]
    InvalidStorePath { error: String },
    #[error("IO error {error}")]
    IoError {
        #[from]
        error: std::io::Error,
    },
}

pub async fn resolve_flake_ref<S>(flake_ref: S) -> Result<(StorePath, NarHash), FlakeError>
where
    S: AsRef<str>,
{
    let mut child = Command::new("nix")
        .args(&[
            "--extra-experimental-features",
            "nix-command flakes",
            "flake",
            "metadata",
            "--json",
        ])
        .arg(flake_ref.as_ref())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;

    let stdout = child.stdout.take().expect("stdout is piped");

    let mut value: serde_json::Value = serde_json::from_reader(stdout)?;

    let store_path: serde_json::Value = value["path"].take();
    let store_path: String = serde_json::from_value(store_path)?;
    let store_path =
        StorePath::try_from(store_path).map_err(|error| FlakeError::InvalidStorePath { error })?;

    let nar_hash: serde_json::Value = value["locked"]["narHash"].take();
    let nar_hash: String = serde_json::from_value(nar_hash)?;
    let nar_hash = NarHash::from_sri(nar_hash);

    log::info!("resolved {} to {}", flake_ref.as_ref(), store_path);

    Ok((store_path, nar_hash))
}

#[derive(Deserialize, Clone)]
struct FlakeArchive {
    inputs: HashMap<String, Box<FlakeArchive>>,
    path: String,
}

pub async fn gather_flake_inputs(store_path: &StorePath) -> Result<Vec<StorePath>, FlakeError> {
    log::debug!("gathering flake inputs of flake {}", store_path);

    let mut child = Command::new("nix")
        .args(&[
            "--extra-experimental-features",
            "nix-command flakes",
            "flake",
            "archive",
            "--json",
        ])
        .arg(store_path.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;

    let stdout = child.stdout.take().expect("stdout is piped");
    let archive = serde_json::from_reader::<_, FlakeArchive>(stdout)?;

    let mut archives = vec![archive];
    let mut closure: Vec<StorePath> = Vec::new();

    while let Some(archive) = archives.pop() {
        closure.push(
            archive
                .path
                .try_into()
                .map_err(|error| FlakeError::InvalidStorePath { error })?,
        );
        for input in archive.inputs {
            archives.push(*input.1.clone())
        }
    }

    Ok(closure)
}

#[cfg(test)]
mod tests {
    use pubsub_util::init_logger;

    use super::*;

    #[tokio::test]
    async fn gather() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logger();

        let flake_ref = "github:nix-community/NixNG";
        let (store_path, _) = resolve_flake_ref(flake_ref).await.unwrap();

        let flake_inputs = gather_flake_inputs(&store_path).await.unwrap();
        assert_eq!(flake_inputs.len(), 4);

        Ok(())
    }
}
