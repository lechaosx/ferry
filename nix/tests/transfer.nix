{ lib, pkgs, pairedTest, ... }:
pairedTest "transfer" {
  # As with a cable between two fresh installations: nothing but link-local addresses, and equal names.
  networking.interfaces.eth1 = {
    ipv4.addresses = lib.mkForce [ ];
    ipv6.addresses = lib.mkForce [ ];
  };
  services.avahi.settings.server.host-name = "nixos";
  environment.systemPackages = [ pkgs.dosfstools ];
  # Past the limit that is set below, writing then fails, as in a file system, instead of ending Ferry.
  systemd.services.ferry.script = lib.mkBefore "trap '' XFSZ";
} ''
  sender.succeed(
      "su alice -c \"cd && mkdir -p photos/2026/12 photos/empty && touch photos/nothing"
      " && head -c 50M /dev/urandom > photos/2026/large && echo x > photos/2026/12/\\$(printf '\\377\\376.jpg')"
      " && echo '#!/bin/sh' > photos/run && chmod +x photos/run"
      " && find photos -exec touch -d '2001-02-03 04:05:06.789' {} +\""
  )

  command(sender, "add /home/alice/photos")

  assert_arrives("photos")
  receiver.succeed("test -x /home/alice/received/photos/run")
  [name, other] = [events(pc, '.peers | length > 0')[-1]["peers"][0]["name"] for pc in [sender, receiver]]
  assert name != other, name

  # Stands in for a file system with a limit, such as the 4 GiB of FAT.
  receiver.succeed("prlimit --pid $(pgrep headless) --fsize=20000000:")
  command(sender, "add /home/alice/photos")
  [end] = events(receiver, finished("receiving", "photos (2)"))
  assert end["state"] == "done" and end["details"]["missing"] == ["photos/2026/large"], end
  receiver.succeed("cd /home/alice/received && rm photos/2026/large && diff -r photos 'photos (2)'")

  # A memory stick with a file system that knows neither these names nor, here, how to set times.
  receiver.succeed(
      "truncate -s 64M /stick && mkfs.vfat /stick && mkdir -p /mnt/stick"
      " && mount -o loop,umask=000,allow_utime=0000 /stick /mnt/stick"
  )
  sender.succeed("su alice -c 'cd && mkdir notes notes/8:00 && echo x | tee notes/8:00/a notes/what? notes/plan notes/PLAN'")
  command(receiver, "receive-into /mnt/stick")
  command(sender, "add /home/alice/notes")
  [end] = events(receiver, finished("receiving", "notes"))
  assert end["state"] == "done", end
  assert len(end["details"]["missing"]) == 4, end
  assert "x" == receiver.succeed("cat /mnt/stick/notes/*").strip()
''
