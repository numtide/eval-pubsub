{
  pkgs,
  pubsub,
  lib ? pkgs.lib,
  nixosModules,
}:

let
  pubsub-submitter = lib.getExe' pubsub "pubsub-submitter";
  pubsub-builder = lib.getExe' pubsub "pubsub-builder";
  pubsub-cli = lib.getExe' pubsub "pubsub-cli";

  helloDrvPath =
    builtins.unsafeDiscardStringContext
      ((import ./subflake/flake.nix).outputs { }).evalJobs.hello.drvPath;

  flake = "${./flake}";
  subflake = "${./subflake}";

  submitJob = pkgs.writeText "submit-job.json" (
    builtins.toJSON {
      EvalJob.Flake = {
        flake_ref = "path:${flake}";
        attrs = [ "evalJobs" ];
      };
    }
  );
in

pkgs.testers.runNixOSTest {
  name = "pubsub-e2e";

  nodes = {
    submitter = {
      imports = [
        nixosModules."pubsubSubmitter"
      ];

      system.extraDependencies = [
        flake
        subflake
      ];

      environment = {
        systemPackages = [
          pubsub
        ];
        sessionVariables."JOB_JSON" = submitJob;
      };

      virtualisation.cores = 4;

      nix.settings = {
        trusted-users = [ "pubsub-builder" ];
      };

      services.postgresql = {
        enable = true;
        package = pkgs.postgresql_18;
        ensureDatabases = [ "pubsub-submitter" ];
        ensureUsers = [
          {
            name = "pubsub-submitter";
            ensureDBOwnership = true;
          }
        ];
      };

      systemd.services."pubsub-submitter".environment."RUST_BACKTRACE" = "1";
      services.pubsub.submitter = {
        enable = true;
        openFirewall = true;
        logLevel = "pubsub_=trace";
      };

      virtualisation.forwardPorts = [
        {
          from = "host";
          host.port = 2221;
          guest.port = 22;
        }
      ];
      services.openssh.enable = true;
      users.users."root".openssh.authorizedKeys.keys = [
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFVkFvalffJ/SMjJGG3WPiqCqFygnWzhGUaeALBIoCsJ cardno:23_148_290"
      ];
    };

    builder = {
      imports = [
        nixosModules."pubsubBuilder"
      ];

      nix.settings = {
        trusted-users = [ "pubsub-builder" ];
        experimental-features = [
          "nix-command"
          "flakes"
        ];
      };

      systemd.services."pubsub-builder".environment."RUST_BACKTRACE" = "1";
      services.pubsub.builder = {
        enable = true;
        logLevel = "pubsub_=trace";

        settings = {
          submitter = "http://submitter:10000";
        };
      };

      virtualisation.forwardPorts = [
        {
          from = "host";
          host.port = 2222;
          guest.port = 22;
        }
      ];
      services.openssh.enable = true;
      users.users."root".openssh.authorizedKeys.keys = [
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFVkFvalffJ/SMjJGG3WPiqCqFygnWzhGUaeALBIoCsJ cardno:23_148_290"
      ];
    };
  };

  testScript = ''
    __pubsub_cli = "${pubsub-cli}"
    __jq = "${lib.getExe pkgs.jq}"
    __submit_job = "${submitJob}"
    __hello_drv_path = "${helloDrvPath}"
    __flake_path =  "${flake}"
    __subflake_path = "${subflake}"

    ${builtins.readFile ./test.py}
  '';
}
