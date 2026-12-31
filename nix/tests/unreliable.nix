{ ferryModule, pairedTest, ... }:
# With the module, which makes BBR available. Without BBR, this loss would make the copy very slow.
pairedTest "unreliable" { imports = [ ferryModule ]; programs.ferry.enable = true; } ''
  sender.succeed("su alice -c 'cd && mkdir many && head -c 100M /dev/urandom | split -b 100K - many/'")
  for pc in [sender, receiver]:
      pc.succeed("tc qdisc add dev eth1 root netem delay 100ms loss 5%")
  assert "cubic" in sender.succeed("sysctl net.ipv4.tcp_congestion_control")
  assert "bbr" in sender.succeed("ss -tin state established")

  command(sender, "add /home/alice/many")
  events(receiver, ".details.done? > 10000000")
  receiver.block()
  for pc in [sender, receiver]:
      events(pc, 'has("reconnecting")')
  receiver.fail("ls /home/alice/received/many")
  receiver.unblock()

  assert_arrives("many")
  for pc in [sender, receiver]:
      assert len(events(pc, 'has("code")')) == 1
''
