This project is a Work In Progress - it's not deployed anywhere, and we're just hashing it out. Backwards compat is not a concern.

Build and test (there is no global cargo; use the flake's dev shell):

```bash
nix develop -c cargo build
nix develop -c cargo test
nix develop -c cargo clippy --all-targets -- -D warnings
nix develop -c cargo fmt --check
```
