{
  inputs."flake-utils" = {
    url = "github:numtide/flake-utils";
  };

  inputs."treefmt-nix" = {
    url = "github:numtide/treefmt-nix";
    inputs."nixpkgs".follows = "nixpkgs";
  };

  inputs."nixpkgs" = {
    url = "https://channels.nixos.org/nixos-26.05/nixexprs.tar.zst";
  };

  inputs."crane" = {
    url = "github:ipetkov/crane";
  };

  outputs =
    inputs:
    let
      inherit (inputs."nixpkgs")
        lib
        ;

      pkgs' = lib.genAttrs systems (system: inputs."nixpkgs".legacyPackages.${system});
      systems = inputs."flake-utils".lib.defaultSystems ++ [
        "riscv-linux"
        "armv7l-linux"
      ];
    in
    {
      nixosModules = {
        pubsubSubmitter = lib.modules.importApply ./nix/nixos/modules/submitter.nix {
          pubsubRecipe = ./nix/package.nix;
        };
        pubsubBuilder = lib.modules.importApply ./nix/nixos/modules/builder.nix {
          pubsubRecipe = ./nix/package.nix;
        };
      };
    }
    // inputs."flake-utils".lib.eachSystem systems (
      system:
      let
        pkgs = pkgs'.${system};
        treefmtEval = inputs."treefmt-nix".lib.evalModule pkgs ./treefmt.nix;
        craneLib = inputs."crane".mkLib pkgs;
      in
      {
        devShells = {
          default = pkgs.mkShell {
            shellHook = ''
              export FLAKE_ROOT=$PWD
              export DATABASE_URL="postgres:///pubsub?host=$(realpath $FLAKE_ROOT/postgres/)"

              . ${./shell-hook.sh}
            '';
            inputsFrom = [ inputs."self".packages.${system}.default ];

            packages = with pkgs; [
              cargo-expand
              rustfmt
              nixfmt
              treefmtEval.config.build.wrapper
              rust-analyzer
              plantuml
              diesel-cli
              nix-eval-jobs
              xxd
              jq
            ];
          };
        };

        packages.default = pkgs.callPackage ./nix/package.nix { inherit craneLib; };

        checks = lib.optionalAttrs (lib.elem system lib.platforms.linux) {
          e2e = import ./nix/e2e {
            inherit pkgs;
            pubsub = inputs.self.packages.${system}.default;
            inherit (inputs."self") nixosModules;
          };
        };
      }
    );
}
