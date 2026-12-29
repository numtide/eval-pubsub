{
  lib,
  craneLib,
  protobuf,
  libpq,
}:

craneLib.buildPackage {
  pname = "pubsub-eval";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      (craneLib.fileset.commonCargoSources ../.)
      (lib.fileset.fileFilter (file: file.hasExt "proto") ../.)
      ../pubsub-submitter/migrations
      ../pubsub-nix/src/wire/flake.nar
    ];
  };

  cargoTestExtraArgs = lib.join " " [
    "--"
    "--skip tests::test_get_closure"
    "--skip tests::handshake"
    "--skip flake::tests::gather"
    "--skip tests::get_nar"
  ];

  nativeBuildInputs = [ protobuf ];
  buildInputs = [ libpq ];
}
