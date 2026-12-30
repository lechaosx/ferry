# Ferry

Move files between two Linux PCs without a USB stick.

Open Ferry on both PCs, check that they show the same code, and send files from one. They arrive on the
other.

> **In development:** there is no app to install yet. This page describes what Ferry is being built to do.

## What it does

- **Needs no setup.** The PCs find each other over a shared network, an Ethernet or Thunderbolt cable, or
  Wi-Fi Direct. Connections Ferry creates are removed when it closes.
- **Keeps files between the two PCs.** They travel directly and encrypted, without an account or a cloud.
- **Copes with bad connections.** If the link drops, the copy continues once it is back.
- **Is fast** for big files and for folders with thousands of small ones.
- **Shows where files go.** They land in the folder you choose, Downloads by default, and never replace
  a file you already have.

## Requirements

Two Linux PCs with [Nix](https://nixos.org). The app is made for GNOME, and a NixOS module will open the
ports it needs.

## More

- [Design](docs/superpowers/specs/2026-12-29-ferry-design.md): what Ferry does and why it is built this way
- [Plan](docs/superpowers/plans/2026-12-29-ferry.md): the steps and what was measured along the way

## License

[MIT](LICENSE)
