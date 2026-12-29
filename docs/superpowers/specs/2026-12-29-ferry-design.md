# Ferry: design

Working name. Items marked **(call)** were proposed by Claude, not requested by the user.

## Why

Moving files between two PCs today means carrying a USB stick, which is annoying. Ferry replaces it:
open the app on both PCs, connect over whatever link is available, drag files in on one side and out
on the other.

## Goals

- Minimal, very responsive, native GNOME look.
- PCs find each other without setup beyond opening the app or plugging in a cable.
- Nothing is transferred until the receiving side selects it, so a sender cannot flood a receiver.
- A dropped link pauses a copy, which continues after reconnecting while both apps stay open.
- Networks Ferry creates are never stored and disappear when it exits or crashes.
- Reuse existing technology; write only what is missing.

## Non-goals

- Windows, macOS, and Linux packaging other than Nix.
- A temporary Wi-Fi hotspot: rejected by the user.
- File data over Bluetooth: about 2 Mbit/s at best **(call)**.
- Sync, history, accounts, transfer over the internet, more than one peer at a time **(call)**.

## Approaches

1. **Transfer when added.** Files copy to the receiver immediately and are dragged out once complete.
   Lets the sender flood the receiver. Rejected by the user.
2. **Stream while the file manager copies.** Chosen by the user. A virtual folder serves bytes as they
   arrive, straight into the final file. Needs no temporary space, and the file manager shows real
   progress. A copy abandoned midway leaves an incomplete file, possibly over an existing one; the user
   accepts that risk and drags again or deletes the file.
3. **Download on selection, then hand over a complete file.** Never leaves an incomplete file, but
   needs temporary space and a second copy, and the file manager looks stuck. Rejected by the user.

Extending an existing app was considered. Flying Carpet, Warp, Packet and LocalSend each miss most of
the links, resume, or drag-out. rsync cannot serve the reads of a virtual folder.

## What the user sees

    ┌ Ferry ──────────────────────────┐   ┌ thinkpad · Ethernet ▾ ──────────┐
    │ Nearby                          │   │ From thinkpad                   │
    │  thinkpad     Ethernet          │   │  photos/        2.1 GB          │
    │  desktop      Wi-Fi             │   │  report.pdf     ▓▓▓▓░░ 64 %  ✕  │
    │                                 │   │ From this PC                    │
    │                                 │   │  notes.txt                      │
    └─────────────────────────────────┘   └─────────────────────────────────┘

1. Each PC appears once, with its best link. The user can prefer another link; if that one is lost,
   Ferry uses any other link already up and moves back when it returns **(call)**.
2. Selecting a PC shows the same six-digit code on both screens; both users confirm. Nothing is
   remembered after the app closes **(call)**.
3. Files and folders dropped into the window appear on both sides at once. Only names, sizes and
   attributes are sent. The adding side can remove an entry. Two different entries with the same name
   are numbered; adding the same path again replaces its entry **(call)**.
4. Dragging an entry into the file manager downloads it. Ferry also shows progress and can cancel.
5. "Save to…" does the same without dragging. Copy and paste work in both directions **(call)**.
6. Closing the app asks first while a copy is running **(call)**.

## Dragging out

GTK does not tell the source application where a drop landed, and Nautilus accepts only files that
have a path. Ferry therefore exposes entries through a private read-only FUSE mount in
`$XDG_RUNTIME_DIR`:

- Listing and `stat` answer from metadata without downloading.
- `read` fetches from the peer, reading ahead, and waits while the link is down.
- Reads take effect only after a drop or an explicit copy. Before that they wait, and fail if the drag
  is cancelled, so hovering or indexing never starts a download **(call)**.
- Only copying is offered, never moving.

"Save to…" knows its target, so it checks for free space, downloads to `<name>.ferry-part` there and
renames it when complete. Cancelling or failing deletes the partial file **(call)**.

**Known limits.** A drag-out that is cancelled, or whose app closes or crashes, leaves an incomplete
file under its real name, and a file it was overwriting is lost. While the link is down, the file
manager's Cancel does not react; Ferry's does. A crash during "Save to…" leaves the `.ferry-part` file.

## Interruptions

| Event | Behaviour |
|---|---|
| Loss or noise | Handled by the transport |
| Link disappears | Continue over another link already up, from the last received byte |
| No link left, or the peer crashed | Show "Reconnecting" and keep the copy waiting until the link returns or the user cancels **(call)** |
| Link returns while both apps still run | Reconnect without a new code and continue |
| User cancels, or the peer closes the app | Waiting reads fail and the copy ends |
| Source file changed or deleted since it was added | That file fails with an explanation; adding it again offers the new version |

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
- **Avahi** for discovery on every network interface. Ferry passes the addresses it finds to iroh,
  whose own discovery omits a cable's link-local address while Wi-Fi is connected. Avahi and Bluetooth
  announce the same random per-start identifier, so each PC is listed once.
- **iroh** for encrypted QUIC connections and switching links, with relays and its own discovery
  disabled. If it falls short in the first proof, use quinn. Files are read by offset over this
  connection, so resuming means asking again from the last offset.
- A new identity key on every start. The pairing code must resist an attacker who searches for
  matching keys, so nonces are committed before they are revealed.
- Names from the peer are untrusted: path separators, `..` and duplicates within a folder are rejected.
- Modification time and the executable bit are preserved. Symlinks and special files are skipped, and
  the user is told how many **(call)**.
- A Nix flake with the package and a NixOS module that enables Avahi and opens the ports Ferry needs.
  NetworkManager is required for links 2 and 3; without it, link 1 still works.

## Verification

- **NixOS VM tests with two machines:** discovery, pairing, transfer under packet loss, link removal
  and return, permanent loss, peer crash, a direct cable with and without another network, and removal of temporary profiles after `kill -9`.
- **On a real GNOME desktop:** dragging into Nautilus, including a long stall, cancel, overwrite, and
  suspending while a read waits.
- **On two real PCs:** Bluetooth, Wi-Fi Direct, Thunderbolt. Untested until a second PC is available.

The build starts by proving the riskiest assumptions: a waiting `read` in real Nautilus, and iroh moving between a regular network and a link-local cable. Bluetooth and Wi-Fi Direct are
built last, so the rest is usable without them.
