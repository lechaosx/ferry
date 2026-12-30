{
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      system = "x86_64-linux";
      pkgs = nixpkgs.legacyPackages.${system};
      ferry = pkgs.rustPlatform.buildRustPackage {
        name = "ferry";
        src = pkgs.lib.fileset.toSource {
          root = ./.;
          fileset = pkgs.lib.fileset.unions [ ./Cargo.toml ./Cargo.lock ./src ./examples ];
        };
        cargoLock.lockFile = ./Cargo.lock;
        nativeBuildInputs = [ pkgs.pkg-config ];
        buildInputs = [ pkgs.aws-lc ];
        cargoBuildFlags = [ "--lib" "--examples" ];
        # For the VM tests.
        outputs = [ "out" "headless" ];
        postInstall = ''
          install -D target/${pkgs.stdenv.hostPlatform.rust.cargoShortTarget}/release/examples/headless -t $headless/bin
        '';
      };
      test = name: pkgs.callPackage ./nix/tests/${name}.nix (import ./nix/tests/common.nix { inherit pkgs self; });
    in
    {
      packages.${system}.default = ferry;
      nixosModules.default = import ./nix/module.nix self;
      devShells.${system}.default = pkgs.mkShell {
        inputsFrom = [ ferry ];
        packages = with pkgs; [ clippy rustfmt rust-analyzer ];
      };
      checks.${system} = pkgs.lib.genAttrs [ "transfer" "unreliable" "asleep" "delay" ] test;
    };
}
