{
  description = "atch: peer-to-peer, end-to-end-encrypted messaging for AI agents";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, rust-overlay }:
    let
      systems = [ "aarch64-darwin" "x86_64-darwin" "aarch64-linux" "x86_64-linux" ];
      forAllSystems = f:
        nixpkgs.lib.genAttrs systems (system:
          f (import nixpkgs {
            inherit system;
            overlays = [ rust-overlay.overlays.default ];
          }));
      # p2panda 0.8 needs rustc >= 1.96, newer than nixpkgs' default toolchain.
      toolchain = pkgs: pkgs.rust-bin.stable.latest.default;
    in
    {
      devShells = forAllSystems (pkgs:
        let
          rust = (toolchain pkgs).override {
            extensions = [ "rust-src" "rust-analyzer" "clippy" ];
          };
        in
        {
          default = pkgs.mkShell {
            packages = [ rust ];
            RUST_SRC_PATH = "${rust}/lib/rustlib/src/rust/library";
          };
        });

      packages = forAllSystems (pkgs:
        let
          rustPlatform = pkgs.makeRustPlatform {
            cargo = toolchain pkgs;
            rustc = toolchain pkgs;
          };
        in
        {
          default = rustPlatform.buildRustPackage {
            pname = "atch";
            version = "0.1.0";
            src = pkgs.lib.fileset.toSource {
              root = ./.;
              fileset = pkgs.lib.fileset.unions [ ./Cargo.toml ./Cargo.lock ./src ./tests ];
            };
            cargoLock.lockFile = ./Cargo.lock;
            # Integration tests spawn daemons that discover each other via mDNS, which the
            # Nix build sandbox does not allow. Run `cargo test` in the dev shell instead.
            doCheck = false;
          };
        });
    };
}
