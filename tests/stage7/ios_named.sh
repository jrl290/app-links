#!/bin/zsh
# The backup node the home node names (RFed.md §7.3, item 25; app-links APPS-NEW-PROTOCOL-PLAN.md §7),
# in the iOS app, on the M5's simulator (RFed-side-by-side, the moved app of stages 4 and 5 with its own
# data) and stage 7's two-node rig: s7.sh start, then p_device.mjs as P at the backup node B.
#   ios_named.sh
# The app starts with Automatic Backup Node on, the default, and no backup kept: what an earlier run
# kept (the node home named, what was brought there) is removed first, since B's store is new each run.
# Home A names B, its one peer that takes backup. What arrived
# is read from the app's own store (its App Group's default.store), the device's registration at B
# from B's store. The wake's push is written to a file (3b); the extension's record, as 4b says.
# The waits are bounds of this check, not of the app.
cd ~/Offline/apps-new-protocol
RUN=$(cat s7.path); B=$(cat $RUN/backup-node.hash)
SIM=4FD95E41-E14F-4FEA-A8A9-B39BEDF93525; APP=com.newendian.Retichat; PY=~/Offline/Reticulum/.venv/bin/python
CH=public.stage4
STORE="$(xcrun simctl get_app_container $SIM $APP groups | awk '{print $2}')/Library/Application Support/default.store"
pass=0; fail=0
check() { if eval "$2"; then echo "$(date +%T) PASS $1"; pass=$((pass+1)); else echo "$(date +%T) FAIL $1"; fail=$((fail+1)); fi; }
waitfor() { local end=$((SECONDS+$2)); until eval "$1" || [ $SECONDS -ge $end ]; do sleep 2; done; eval "$1"; }
N=0
launch() {
  N=$((N+1)); LOG=$RUN/ios-$N.log
  nohup $PY -u ~/Offline/Reticulum/RFed-python/tests/apps/console.py $LOG xcrun simctl launch --console-pty $SIM $APP \
    -default_tcp_enabled NO -auto_interface_enabled NO -rtnode_bluetooth_enabled NO -filter_strangers NO \
    > /dev/null 2>&1 < /dev/null &
}
stop() { xcrun simctl terminate $SIM $APP 2>/dev/null; pkill -f "console.py $RUN/ios-" 2>/dev/null; sleep 2; }
logged() { grep -qE "$1" $LOG 2>/dev/null; }
show() { grep -E "RfedBackup|RfedHello" $LOG | grep -vE "Notice|Debug" | cut -c1-200 | tail -6 | sed 's/^/    /'; }
atB() { sqlite3 "file:$RUN/backup-node/rfed.db?mode=ro" "select active from devices where lower(hex(address)) = '$ME'"; }
stored() { sqlite3 "file:$STORE?mode=ro" "select count(*) from $1 where ZCONTENT like '%$2%'"; }

stop
# No backup kept: the app's preference removed with the simulator shut down (as ios.sh's point edits
# it), and no activation left by the notification extension in the app group.
PLIST="$(xcrun simctl get_app_container $SIM $APP data)/Library/Preferences/$APP.plist"
GROUP=$(xcrun simctl get_app_container $SIM $APP groups | awk '$1 == "group.com.newendian.Retichat" {print $2}')
xcrun simctl shutdown $SIM
/usr/libexec/PlistBuddy -c "Delete :rfed_backup_kept" "$PLIST" > /dev/null 2>&1
rm -f "$GROUP/rfed_backup_activated.txt"
xcrun simctl boot $SIM; xcrun simctl bootstatus $SIM -b > /dev/null
check "no backup kept at the start" '! plutil -p "$PLIST" | grep -q rfed_backup_kept'

# 1. Home's hello; home asked, and B, the node it names, taken and brought in step at once.
launch
check "home named B, and the app took it" 'waitfor "logged \"the backup node home named: ${B:0:8}\"" 120'
check "the backup brought in step" 'waitfor "logged \"in step at the backup ${B:0:8}: brought\"" 120'
# The app's LXMF address: its registration at B, the one that is neither P's nor the Android app's.
PADDR=$(grep -m1 '"event":"ready"' $RUN/P.out | grep -oE '"lxmfDest":"[0-9a-f]{32}"' | cut -d'"' -f4)
ME=$(sqlite3 "file:$RUN/backup-node/rfed.db?mode=ro" "select lower(hex(address)) from devices order by hello desc" | grep -v -e "$PADDR" -e d4db273983fb4935ef93dfdd0da61572 | head -1)
echo "app $ME; backup B $B"
check "B: the device's registration is silent" '[ -n "$ME" ] && [ "$(atB)" = 0 ]'
show
echo "JOIN $CH" >> $RUN/P.commands; sleep 4

# 2. Home stopped; a post (P, at B) and a chat (the stock LXMF peer, at B) meanwhile.
zsh s7.sh home-stop; sleep 3
echo "POST $CH ios-while-home-down" >> $RUN/P.commands
echo "PROPAGATE $ME ios-chat-while-home-down" > $RUN/peer/commands
check "the peer's chat taken by B's LXMF" 'waitfor "grep -q \"SENT [0-9a-f]* .ios-chat-while-home-down.\" $RUN/peer.log" 60'

# 3. A start with home down: home first, then the backup serves with since; what arrived meanwhile.
stop; launch
check "home cannot be linked: the backup serves" 'waitfor "logged \"over: home cannot be linked; the backup ${B:0:8} serves\"" 180'
check "B: the device's registration is active" 'waitfor "[ \"\$(atB)\" = 1 ]" 20'
check "the post made while home was down, from B" 'waitfor "[ \$(stored ZCHANNELMESSAGEENTITY ios-while-home-down) -ge 1 ]" 90'
check "the chat sent while home was down, from B's LXMF" 'waitfor "[ \$(stored ZMESSAGEENTITY ios-chat-while-home-down) -ge 1 ]" 120'
show

# 3b. With B active and the app stopped, a chat at B wakes the device through its relay there and the
#     Apple bridge, whose push goes to a file and is kept there (a silent registration wakes for nothing,
#     RFed.md §7.1, so only an active one is tried).
stop
PUSHES=s4w/bridge/pushes; n0=$(wc -l < $PUSHES 2>/dev/null | tr -d ' '); n0=${n0:-0}
echo "PROPAGATE $ME ios-wake-via-backup" > $RUN/peer/commands
check "B, active, woke the device through the Apple bridge (a push in the file)" 'waitfor "[ \$(wc -l < $PUSHES | tr -d \" \") -gt $n0 ]" 120'
$PY -c "import json,sys; p=json.loads(open(sys.argv[1]).readlines()[-1]); open(sys.argv[2],'w').write(p['body'])" $PUSHES $RUN/ios-wake.json

# 4. Home started again; a start: home first, then the backup made silent.
zsh s7.sh home-start; sleep 6
stop; launch
# The way back comes on home's announce if the app still runs, else at the start after it: either log.
check "back home: the backup silent again" 'waitfor "cat $RUN/ios-*.log | grep -qE \"back: what waited at the backup ${B:0:8} pulled; its registration is silent\"" 300'
check "B: the device's registration is silent again" 'waitfor "[ \"\$(atB)\" = 0 ]" 20'
show

# 4b. The notification extension and the backup (stage 8). What a simulator cannot show: the extension
#     itself. A push handed over with simctl push is posted as a notification and starts no service
#     extension (the simulator's log: the request added and shown, nothing more), and APNs itself is not
#     used here; so the extension's pull, its active hello at the backup a wake names, and its writing of
#     the record are not run, nor its budget and scheduling on a device. The app's side is: the record
#     written into the app group as the extension writes it (PendingNotification.writeBackupActivated: the
#     backup's rfed.link), the app takes it at its start, once, and with home answering runs the way back.
stop
B_LINK=$($PY -c "import RNS,sys; print(RNS.Destination.hash(bytes.fromhex(sys.argv[1]),'rfed','link').hex())" $B)
printf '%s' $B_LINK > "$GROUP/rfed_backup_activated.txt"
launch
check "the app took the extension's record" 'waitfor "logged \"the notification extension activated the backup ${B:0:8}\"" 120'
check "the record taken once (gone from the app group)" 'waitfor "[ ! -e \"$GROUP/rfed_backup_activated.txt\" ]" 10'
check "home answering, the way back after the record: B silent" 'waitfor "logged \"back: what waited at the backup ${B:0:8} pulled; its registration is silent\"" 300'
check "B: the device's registration is silent" 'waitfor "[ \"\$(atB)\" = 0 ]" 20'
show

# 5. After: a post at B reaches the app through home (node peer sync B to A).
echo "POST $CH ios-after-back" >> $RUN/P.commands
check "P's post at B reached the app through home" 'waitfor "[ \$(stored ZCHANNELMESSAGEENTITY ios-after-back) -ge 1 ]" 120'
stop
echo "$pass passed, $fail failed"
