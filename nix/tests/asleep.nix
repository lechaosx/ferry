{ pairedTest, ... }:
pairedTest "asleep" { } ''
  for sleeping, awake, name in [(receiver, sender, "first"), (sender, receiver, "second")]:
      sender.succeed(f"su alice -c 'head -c 200M /dev/urandom > ~/{name}'")
      # Slow enough that the copy is still running when the PC falls asleep.
      sender.succeed("tc qdisc replace dev eth1 root netem rate 100mbit")
      command(sender, f"add /home/alice/{name}")
      events(awake, f'(.path | strings | endswith("/{name}")) and .details.done? > 10000000')

      before = len(events(awake, 'has("connected")'))
      sleeping.send_monitor_command("stop")
      awake.wait_until_succeeds(
          f"test $(jq -c 'select(.reconnecting)' /run/ferry/events | wc -l) -ge {before}",
          timeout=300,
      )
      sleeping.send_monitor_command("cont")

      assert_arrives(name)
      assert len(events(awake, 'has("code")')) == 1
''
