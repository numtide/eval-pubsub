{
  inputs.subflake.url = "path:///nix/store/687lq2bk6s6c4wgz7sv190wj074x942s-subflake?narHash=sha256-Xa1BlOY/UylVFF0OKpE26iF0D6cSx4mQNl+SPu9h7zI=";
  outputs = { self, subflake }: subflake;
}
