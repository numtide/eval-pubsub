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
      (lib.fileset.maybeMissing ../pubsub-submitter/migrations)
    ];
  };

  nativeBuildInputs = [ protobuf ];
  buildInputs = [ libpq ];

  doCheck = false;
}
