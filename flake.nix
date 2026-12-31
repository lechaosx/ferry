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
          fileset = pkgs.lib.fileset.unions [ ./Cargo.toml ./Cargo.lock ./src ./examples ./data ];
        };
        cargoLock.lockFile = ./Cargo.lock;
        nativeBuildInputs = with pkgs; [ pkg-config wrapGAppsHook4 ];
        buildInputs = with pkgs; [ aws-lc gtk4 libadwaita ];
        # The desktop may have no icon theme with these icons. If it has one, that comes first.
        preFixup = ''
          gappsWrapperArgs+=(--suffix XDG_DATA_DIRS : ${pkgs.adwaita-icon-theme}/share)
        '';
        cargoBuildFlags = [ "--bins" "--examples" ];
        # For the VM tests.
        outputs = [ "out" "headless" ];
        postInstall = ''
          install -Dm644 data/io.github.lechaosx.Ferry.desktop -t $out/share/applications
          install -Dm644 data/io.github.lechaosx.Ferry.svg -t $out/share/icons/hicolor/scalable/apps
          install -Dm644 data/io.github.lechaosx.Ferry-symbolic.svg -t $out/share/icons/hicolor/symbolic/apps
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
      checks.${system} = pkgs.lib.genAttrs [ "transfer" "unreliable" "asleep" "delay" "window" ] test;
    };
}
