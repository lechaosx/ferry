{ pkgs, self }:
let
  ferry = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
  # Everything that matters to Ferry is as in NixOS with GNOME: the firewall is on, and Avahi runs but does
  # not let programs announce themselves.
  desktop = {
    services.avahi.enable = true;
    users.users.alice.isNormalUser = true;
  };
  headless = {
    imports = [ desktop ];
    environment.systemPackages = [ pkgs.jq ];
    systemd.services.ferry = {
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      serviceConfig = {
        User = "alice";
        RuntimeDirectory = "ferry";
        WorkingDirectory = "/home/alice";
      };
      script = ''
        touch /run/ferry/commands
        tail -n +1 -f /run/ferry/commands |
          ${ferry.headless}/bin/headless received \
          > /run/ferry/events
      '';
    };
  };
  # These functions are for PCs with the `headless` module.
  functions = ''
    import json

    def command(pc, line):
        pc.succeed(f"echo '{line}' >> /run/ferry/commands")

    def events(pc, condition):
        """Waits for events that satisfy a jq condition."""
        lines = pc.wait_until_succeeds(f"jq -ce 'select({condition})' /run/ferry/events", timeout=300)
        return [json.loads(line) for line in lines.splitlines()]

    def finished(direction, name):
        ended = '(.state | IN("done", "failed", "refused", "cancelled"))'
        return f'.direction == "{direction}" and (.path | endswith("/{name}")) and {ended}'
  '';
in
{
  inherit ferry desktop headless functions;
  ferryModule = self.nixosModules.default;

  # `module` applies to both PCs. `script` can use the functions; `sender` has connected to `receiver`.
  pairedTest = name: module: script: pkgs.testers.runNixOSTest {
    inherit name;
    defaults.imports = [ headless module ];
    nodes = { sender = { }; receiver = { }; };
    testScript = ''
      ${functions}
      def assert_arrives(name):
          """Waits for a file or folder that was added at the sender and compares both copies."""
          for pc, direction in [(sender, "sending"), (receiver, "receiving")]:
              [end] = events(pc, finished(direction, name))
              assert end["state"] == "done" and end["details"]["missing"] == [], end
          contents = [
              pc.succeed(
                  f"cd /home/alice/{folder} && {{ find {name} -printf '%p %y %m %T@\\n';"
                  f" find {name} -type f -exec sha256sum {{}} +; }} | LC_ALL=C sort | sha256sum"
              )
              for pc, folder in [(sender, "."), (receiver, "received")]
          ]
          assert contents[0] == contents[1], contents
          receiver.fail("ls -d /home/alice/received/*.ferry-part")

      start_all()
      peer = events(sender, '.peers | length > 0')[0]["peers"][0]
      command(sender, f"connect {peer['id']}")
      codes = [events(pc, 'has("code")') for pc in [sender, receiver]]
      assert codes[0] == codes[1], codes
      for pc in [sender, receiver]:
          command(pc, "confirm true")
      for pc in [sender, receiver]:
          events(pc, 'has("connected")')

      ${script}
    '';
  };
}
