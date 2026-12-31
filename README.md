# Ferry

Move files between two Linux PCs without a USB stick.

Open Ferry on both PCs, check that they show the same code, and send files from one. They arrive on the
other.

![Ferry on two PCs, copying files in both directions](docs/screenshot.png)

## Try it

Run this on both PCs. It needs [Nix](https://nixos.org), but no changes to the system and no admin rights:

```sh
nix run github:lechaosx/ferry
```

The first start takes several minutes, because Nix builds Ferry on your PC. If Nix says that `nix-command` or
`flakes` is disabled, use:

```sh
nix --extra-experimental-features "nix-command flakes" run github:lechaosx/ferry
```

> **In development:** Ferry works between PCs in the same network. Connecting them by cable alone or by Wi-Fi
> Direct is not built yet.

## What it does

- **Needs no setup.** The PCs find each other, also when their firewalls block incoming connections.
- **Keeps files between the two PCs.** They travel directly and encrypted, without an account or a cloud.
- **Copes with bad connections.** If the link drops, the copy continues once it is back.
- **Is fast** for big files and for folders with thousands of small ones.
- **Shows where files go.** They land in the folder you choose, Downloads by default, and never replace
  a file you already have.

## Install it on NixOS

`nix run` is enough to use Ferry. The module also adds it to the app grid and to "Open With", opens its ports
(TCP 47474 and UDP 5353), and lets it use BBR, which keeps copies fast on Wi-Fi that loses packets.

Add `github:lechaosx/ferry` to your flake's inputs as `ferry`, then:

```nix
imports = [ ferry.nixosModules.default ];
programs.ferry.enable = true;
```

## Known limits

- If the firewalls of both PCs actively refuse connections instead of ignoring them, Ferry usually cannot
  connect. It then says which port to open on one of them.
- Ferry looks for other PCs through multicast DNS. Guest networks and some company networks block it.
- While the receiving PC's disk catches up, a copy can stand still for a while.
- If Ferry or a PC crashes, the other PC keeps trying to reconnect until you choose "Disconnect".

## More

- [Design](docs/superpowers/specs/2026-12-29-ferry-design.md): what Ferry does and why it is built this way
- [Plan](docs/superpowers/plans/2026-12-29-ferry.md): the steps and what was measured along the way

## License

[MIT](LICENSE)
