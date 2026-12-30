{ pairedTest, ... }:
pairedTest "delay" { } ''
  sender.succeed(
      "su alice -c 'cd && mkdir files && head -c 20480000 /dev/urandom | split -a 3 -b 4096 - files/"
      " && mkdir separate && cp $(ls -d files/* | head -n 1000) separate'"
  )

  def seconds(paths, count):
      """Sends files or folders and returns how long it took."""
      done = '.direction == "sending" and .state == "done"'
      before = int(sender.succeed(f"jq -c 'select({done})' /run/ferry/events | wc -l"))
      started = float(sender.succeed("date +%s.%N"))
      sender.succeed(f"echo \"add $(ls -d {paths} | paste -s)\" >> /run/ferry/commands")
      sender.wait_until_succeeds(
          f"test $(jq -c 'select({done})' /run/ferry/events | wc -l) -eq {before + count}", timeout=300
      )
      # Nothing happens after the end of the last transfer.
      return float(sender.succeed("stat -c %.Y /run/ferry/events")) - started

  cases = [("/home/alice/files", 1), ("/home/alice/separate/*", 1000)]
  without = [min(seconds(*case) for _ in range(3)) for case in cases]
  sender.succeed("tc qdisc add dev eth1 root netem delay 20ms limit 100000")
  delayed = [min(seconds(*case) for _ in range(3)) for case in cases]
  print(f"5000 files in a folder, 1000 separate files: {without} s, with 20 ms delay {delayed} s")
  # At most 500 round trips. One per file would add 100 s and 20 s.
  assert all(slow - fast < 500 * 0.02 for slow, fast in zip(delayed, without))
''
