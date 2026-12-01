use std::io::{Read, Seek, SeekFrom};
use std::{io::Write, process::Stdio};

use std::process::Command;

use pubsub_nar_copy::wire::{NarHash, StorePath};

pub async fn resolve_flake_ref<S>(flake_ref: S) -> Result<(StorePath, NarHash), ()>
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
        .spawn()
        .unwrap();

    let stdout = child.stdout.take().expect("stdout is piped");

    let mut value: serde_json::Value = serde_json::from_reader(stdout).unwrap();

    let store_path: serde_json::Value = value["path"].take();
    let store_path: String = serde_json::from_value(store_path).unwrap();
    let store_path = StorePath::try_from(store_path).unwrap();

    let nar_hash: serde_json::Value = value["locked"]["narHash"].take();
    let nar_hash: String = serde_json::from_value(nar_hash).unwrap();
    let nar_hash = NarHash::from_sri(nar_hash);

    Ok((store_path, nar_hash))
}

pub async fn gather_flake_inputs(
    store_path: &StorePath,
    nar_hash: &NarHash,
) -> Result<Vec<StorePath>, std::io::Error> {
    let mut file = tempfile::NamedTempFile::new()?;

    write!(
        file,
        include_str!("./nix_expr.nix"),
        store_path.to_string(),
        nar_hash.to_sri()
    )?;
    file.flush()?;

    let mut child = Command::new("nix")
        .args(&[
            "--extra-experimental-features",
            "nix-command flakes",
            "eval",
            "--json",
            "--file",
        ])
        .arg(file.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();

    let mut stdout = child.stdout.take().expect("stdout is piped");
    let mut str = String::new();
    stdout.read_to_string(&mut str).unwrap();
    log::debug!("{:?}", str);

    let closure: Vec<StorePath> = serde_json::from_str::<Vec<String>>(str.as_str())
        .unwrap()
        .into_iter()
        .map(StorePath::try_from)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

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
        let (store_path, nar_hash) = resolve_flake_ref(flake_ref).await.unwrap();

        let flake_inputs = gather_flake_inputs(&store_path, &nar_hash).await.unwrap();
        assert_eq!(flake_inputs.len(), 3);

        Ok(())
    }
}
