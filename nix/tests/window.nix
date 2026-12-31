{ pkgs, ferry, desktop, headless, functions, ... }:
let
  letter = pkgs.writeTextDir "letter.txt" "Hello";
in
pkgs.testers.runNixOSTest {
  name = "window";
  enableOCR = true;
  nodes = {
    receiver = headless;
    sender = {
      imports = [ desktop ];
      services.cage = {
        enable = true;
        user = "alice";
        program = pkgs.writeShellScript "ferry" "exec ${ferry}/bin/ferry ${letter}/letter.txt";
        # The VM has no GPU.
        environment = { WLR_RENDERER = "pixman"; GSK_RENDERER = "cairo"; };
      };
      fonts.enableDefaultPackages = true;
    };
  };
  testScript = ''
    ${functions}

    def wait_for_text(text):
        # wait_for_text() of the driver also reads a variant of the picture that makes Tesseract hang.
        retry(lambda _: text in sender.get_screen_text())

    start_all()
    wait_for_text("receiver")
    sender.send_key("ret")
    wait_for_text("same code")
    # From "Cancel" to "Codes Match".
    sender.send_key("shift-tab")
    sender.send_key("ret")
    events(receiver, 'has("code")')
    command(receiver, "confirm true")

    [end] = events(receiver, finished("receiving", "letter.txt"))
    assert end["state"] == "done", end
    assert receiver.succeed("cat /home/alice/received/letter.txt") == "Hello"

    # As with Ctrl+C after `nix run`: the other PC is told, and does not wait for this one to come back.
    sender.succeed("pkill --signal INT --exact .ferry-wrapped")
    events(receiver, '.closed == "ended"')
  '';
}
