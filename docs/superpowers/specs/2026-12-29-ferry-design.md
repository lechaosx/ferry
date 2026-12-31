# Ferry: design

Working name. Items marked **(call)** were proposed by Claude, not requested by the user.

## Why

Moving files between two PCs today means carrying a USB stick, which is annoying. Ferry replaces it:
open the app on both PCs, connect over whatever link is available, send files from one side and they
arrive on the other.

## Goals

- Minimal, very responsive, native GNOME look.
- PCs find each other without setup beyond opening the app or plugging in a cable.
- `nix run` is enough: no change to the system's configuration and no administrator rights.
- It is always clear where the files are on each PC.
- Files transfer as soon as they are added, only between PCs whose users paired them, and either side can
  cancel.
- A dropped link pauses a copy, which continues after reconnecting while both apps stay open.
- As fast as possible, both for big files and for many small ones: the time to copy a folder must not
  grow with a network round trip per file.
- Networks Ferry creates are never stored and disappear when it exits or crashes.
- Reuse existing technology; write only what is missing.

## Non-goals

- Windows, macOS, and Linux packaging other than Nix.
- A temporary Wi-Fi hotspot: rejected by the user.
- File data over Bluetooth: about 2 Mbit/s at best **(call)**.
- Sync, history, accounts, transfer over the internet, more than one peer at a time **(call)**.

## Approaches

1. **Transfer when added.** Chosen by the user. Files land in an ordinary folder on the other PC. Pairing,
   cancelling and a check for free space protect the receiver from being flooded.
2. **The receiver selects what to save.** Full control, at the price of a step for every transfer. Chosen
   first, then dropped by the user.
3. **Drag out.** Dropped by the user after trials. GTK never tells an application where a drop landed, so
   the file manager has to read the files from a virtual folder. While it waits for the network the PC
   cannot sleep, an abandoned copy leaves an incomplete file, and it copies files one at a time.
4. **A shared folder.** A virtual one has the problems of drag-out. A real one that is watched for new
   files needs a second copy on the sending PC and raises the questions of a sync tool, such as what
   deleting a file means.

Extending an existing app was considered. Flying Carpet, Warp, Packet and LocalSend each miss most of
the links or resume.

## What the user sees

    ┌ thinkpad · Ethernet ▾ ───────────────────┐
    │ Received              in ~/Downloads ▾   │
    │  photos        2.1 GB   ▓▓▓░ 64 %    ✕   │
    │  report.pdf    340 KB   Show in Files    │
    │                                          │
    │ Sent                     Send Files | ▾  │
    │  slides.odp    12 MB    ✓                │
    │  ~/Work/slides.odp                       │
    │                                          │
    │        Drop files anywhere to send       │
    └──────────────────────────────────────────┘

Before connecting, the window lists the PCs nearby. "Disconnect" returns there. If the other PC leaves, the
lists stay until the user returns.

1. Each PC appears once, with its best link. The user can prefer another link; if that one is lost,
   Ferry uses any other link already up and moves back when it returns **(call)**.
2. Selecting a PC shows the same six-digit code on both screens; both users confirm. Nothing is
   remembered after the app closes **(call)**.
3. "Send Files" opens a file picker. The arrow beside it offers "Send Folders…", because the picker cannot
   offer both at once. Dropping or pasting files and folders into the window is a shortcut for it.
4. Every added file or folder is one transfer and starts at once; several are sent in the order they were
   added **(call)**. Both PCs can send at the same time. Both list every transfer, see the same progress
   and can cancel. "Sent" appears once the other PC has the complete file.
5. Received and sent files are listed in separate sections **(call)**. The heading of "Received" names the
   folder files go to, before anything arrives. It is Downloads until the user picks another, which
   applies to transfers that start later **(call)**.
6. A received entry offers "Show in Files", and shows its path if it went to another folder than the
   heading names or got another name. A sent entry shows the path of the original.
7. "Open With" in the file manager sends a file to the connected PC. Without a connection, the files wait
   in the window until a PC is connected **(call)**.
8. Closing the app and disconnecting ask first while a transfer is running **(call)**.

## Receiving

- A transfer that does not fit on the receiving disk is refused before it starts, on both screens.
- Ferry writes to `<name>.ferry-part` in the receiving folder and renames it when complete. An existing
  file is never replaced; the new one becomes `name (2)` **(call)**.
- Cancelling or failing deletes the partial file or folder **(call)**. A crash leaves it behind, clearly
  named.
- A folder arrives as a continuous stream of files, without waiting for a reply per file.

## Interruptions

| Event | Behaviour |
|---|---|
| Loss or noise | Handled by the transport |
| Link disappears | Continue over another link already up, from the last received byte |
| No link left, or the peer crashed | Show "Reconnecting" and wait until the link returns or the user cancels **(call)** |
| Link returns, or a PC wakes from sleep, while both apps still run | Reconnect without a new code and continue |
| User cancels, or the peer closes the app | The copy ends and its partial data is deleted |
| Source file changes or disappears before it was copied completely | That file is reported on both sides; the rest of a folder continues |

## Links

Tried in this order:

1. **Any network both PCs are already on**, including IPv6 link-local.
2. **Ethernet cable or Thunderbolt/USB4 between the PCs.** If a wired device has a carrier but got no
   address, activate a link-local NetworkManager profile. A device that is already connected is never
   touched.
3. **Wi-Fi Direct**, through NetworkManager as it is today. Both apps must start the connection at
   about the same time, because NetworkManager cannot accept an incoming request. Upstream bugs are
   accepted: an attempt has a time limit, fails with a clear message and leaves other links alone. It
   starts only when a user asks for it, never in the middle of a transfer **(call)**.

**Bluetooth** finds nearby PCs running Ferry and coordinates the Wi-Fi Direct attempt, so Wi-Fi Direct
needs it on both PCs; if it is off, the app offers to turn it on. The other PC asks its user before
changing any network. The six-digit code is then compared over the new link, as on every other link
**(call)**.

Temporary profiles use `persist=volatile`, `bind-activation=dbus-client` and permissions limited to
the current user, so NetworkManager removes them when Ferry leaves D-Bus and asks for no password.

Ordinary USB ports cannot connect two PCs with a plain cable; USB means Thunderbolt/USB4.

## How it is built

- Rust, GTK4, libadwaita. The UI thread does no file or network I/O.
- **mDNS** for discovery on every network interface, including a cable's link-local address. Ferry announces
  itself instead of asking Avahi, because NixOS turns announcing through Avahi off by default. mDNS and
  Bluetooth announce the same random per-start identifier, so each PC is listed once.
- Both PCs dial each other at the same time, so that a firewall which drops incoming connections takes the
  other PC's attempt for the answer to its own. Each uses a new random port for this and announces it through
  mDNS. Ferry's fixed port is dialled as well.
- One **TLS over TCP** connection (rustls). It measured faster than QUIC with quinn, for less CPU time.
  When it is lost, Ferry redials all known addresses of the peer and continues from the last received byte.
- The two PCs agree on a protocol version when they connect. If they have none in common, both users are told
  to update Ferry. This leaves room for faster transports later.
- **BBR** congestion control on Ferry's own connection where the kernel offers it: with Linux's default,
  a few percent of packet loss leaves a small fraction of the speed **(call)**.
- Ferry's own stream for the files, reading and creating many small files at once. rsync was as fast for big
  files but slower for small ones, and after an interruption it can keep outdated data without an error.
- A new identity key on every start. The pairing code must resist an attacker who searches for
  matching keys, so nonces are committed before they are revealed. Every connection is refused unless the
  peer proves the key that was paired.
- Names from the peer are untrusted: path separators, `..` and duplicates within a folder are rejected.
- Modification time and the executable bit are preserved. Symlinks and special files are skipped, and
  the user is told how many **(call)**.
- A Nix flake with the package, and an optional NixOS module that loads the BBR kernel module and opens
  Ferry's port and the one for mDNS.
  NetworkManager is required for links 2 and 3; without it, link 1 still works.

## Verification

- **NixOS VM tests with two machines:** discovery, pairing, transfer under packet loss, link removal
  and return, permanent loss, peer crash, a direct cable with and
  without another network, and removal of temporary profiles after `kill -9`.
- **Speed:** one big file, thousands of small files and a mix, against a local copy of the same data.
- **On a real GNOME desktop:** adding files with the picker, and from Nautilus by dragging and pasting.
- **On two real PCs:** Bluetooth, Wi-Fi Direct, Thunderbolt. Untested until a second PC is available.

Bluetooth and Wi-Fi Direct are built last, so the rest is usable without them.
