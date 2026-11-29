#!/bin/zsh
# Stage 8 of app-links APPS-NEW-PROTOCOL-PLAN.md: stage 4's checks of the iOS app again, after what goes was
# deleted. The moved app in the M5's simulator (RFed-side-by-side: s4-ios's app and its UI driver, its one
# interface row that of ios.sh's point) against stage 4's rig (s4w/Retichat-ios/tests/stage4/rig.sh: the hub,
# the new node A 555b6730, today's node b084e8dc, both test bridges, their pushes to files), with the stock
# LXMF peer and the scripted device of app-links (examples/rfed_device), both at A.
#   check4_ios.sh        starts the rig, runs the checks, stops the rig
#   check4_ios.sh dump   starts the rig and the app, prints the driver's view of the chat list, stops the rig
# What the app received is read from its own store (the App Group's default.store); what it sent, from
# the peer's log and the device's. Its sends are made on its screens (ios.sh drive). The wake's push goes
# to a file; the notification extension is not run (the simulator does not run it for simctl push).
# Not here: the side-by-side run beside today's iOS app. The waits are bounds of this check, not of the app.
cd ~/Offline/apps-new-protocol
PY=~/Offline/Reticulum/.venv/bin/python; SIM=4FD95E41-E14F-4FEA-A8A9-B39BEDF93525; APP=com.newendian.Retichat
A=555b67301ca172f552768afb8c854654; OLD=b084e8dc090e0d5a05b0ee3262983253; PEER=02443728cb651c15bfbb70b66f747c3c
W4=$PWD/s4-ios; L=$W4/logs/ios-app.log; APPS=~/Offline/Reticulum/RFed-python/tests/apps
pass=0; fail=0
check() { if eval "$2"; then echo "$(date +%T) PASS $1"; pass=$((pass+1)); else echo "$(date +%T) FAIL $1"; fail=$((fail+1)); fi; }
waitfor() { local end=$((SECONDS+$2)); until eval "$1" || [ $SECONDS -ge $end ]; do sleep 2; done; eval "$1"; }
mark() { MARK=$(date "+%m-%d %H:%M:%S"); }   # the simulator's clock is the M5's; the log keeps every run
logged() { awk -v t="$MARK" '($1" "$2) >= t' $L | grep -qE "$1"; }
ios() { (export W=$W4; cd $APPS && ./ios.sh "$@"); }
# Started as ios.sh starts it, its radios off on the command line, but with no node named there: a node
# given on the command line overrides what the app saves, so it could not take the default node for good.
start() {
  ios stop > /dev/null 2>&1; pkill -f "console.py $L" 2>/dev/null; sleep 2
  nohup $PY -u $APPS/console.py $L xcrun simctl launch --console-pty $SIM $APP \
    -default_tcp_enabled NO -auto_interface_enabled NO -rtnode_bluetooth_enabled NO -filter_strangers NO > /dev/null 2>&1 < /dev/null &
}
# One driver run; its output kept in the run's drive.log; false when a step found nothing to press.
drive() { local out; out=$(ios drive "$1" 2>&1); print -r -- "$out" >> $RUN/drive.log; ! print -r -- "$out" | grep -qE "MISSING|no out.txt|unknown op"; }
dev() { echo "$1" >> $RUN/device/commands; }
devcount() { grep -c "$1" $RUN/device.log; }

# The rig, the peer (02443728) and the scripted device, both at A, with the identities of stages 4 and 5.
RUN=$PWD/runs/stage8-s4-$(date +%H%M%S); echo $RUN > s4w/run.path
zsh s4w/Retichat-ios/tests/stage4/rig.sh start $RUN $PWD/s4w/ids/new-node $PWD/s4w/ids/old-node | grep -E "GONE|run" | head -3
mkdir -p $RUN/peer; cp runs/stage5-173611/peer/identity $RUN/peer/identity
peer_start() { (nohup $PY -u s4w/Retichat-ios/tests/stage4/lxmf_peer.py $RUN/peer 47305 $A >> $RUN/peer.log 2>&1 < /dev/null & echo $! > $RUN/peer.pid); }
peer_start
D=$RUN/device; mkdir -p $D/rns $D/state; : > $D/commands; cp runs/stage5-173611/device/state/identity $D/state/identity
printf '[reticulum]\n  enable_transport = No\n  share_instance = No\n  panic_on_interface_error = No\n  discover_interfaces = No\n  respond_to_probes = No\n[logging]\n  loglevel = 4\n[interfaces]\n  [[hub]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = 47305\n' > $D/rns/config
(nohup sh -c "tail -f $D/commands | $PWD/s4w/app-links/target/release/examples/rfed_device $D/rns $D/state $A" > $RUN/device.log 2>&1 < /dev/null & echo $! > $RUN/device.pid)
dev NODE; waitfor 'grep -q "\"event\":\"node\"" $RUN/device.log' 60 > /dev/null; dev "OPEN 1"
check "the scripted device's hello at A" 'waitfor "grep -q \"\\\"event\\\":\\\"hello\\\"\" $RUN/device.log" 40'
stop_all() {
  ios stop > /dev/null 2>&1; pkill -f "console.py $L" 2>/dev/null
  echo QUIT > $RUN/peer/commands; dev QUIT; sleep 2
  pkill -f "tail -f $D/commands"; pkill -f "examples/rfed_device $D"; kill $(cat $RUN/peer.pid) 2>/dev/null
  zsh s4w/Retichat-ios/tests/stage4/rig.sh stop $RUN > /dev/null 2>&1
}

# No backup kept from stage 7's runs (this rig has one new node), and today's node the one chosen: the
# app's preferences edited with the simulator shut down, as ios.sh's point edits them.
PLIST="$(xcrun simctl get_app_container $SIM $APP data)/Library/Preferences/$APP.plist"
GROUP=$(xcrun simctl get_app_container $SIM $APP groups | awk '$1 == "group.com.newendian.Retichat" {print $2}')
STORE="$GROUP/Library/Application Support/default.store"
stored() { sqlite3 "file:$STORE?mode=ro" "select count(*) from $1 where ZCONTENT like '%$2%'"; }
ios stop > /dev/null 2>&1; xcrun simctl shutdown $SIM
/usr/libexec/PlistBuddy -c "Delete :rfed_backup_kept" "$PLIST" > /dev/null 2>&1
/usr/libexec/PlistBuddy -c "Delete :rfed_node_identity_hash" -c "Add :rfed_node_identity_hash string $OLD" "$PLIST" > /dev/null 2>&1
rm -f "$GROUP/rfed_backup_activated.txt"
xcrun simctl boot $SIM; xcrun simctl bootstatus $SIM -b > /dev/null

if [ "$1" = dump ]; then
  start; sleep 25
  drive '[{"op":"dump"}]'; cat $RUN/drive.log; stop_all; exit 0
fi
# Its screens, as the driver names them: the chat list's Add (plus), New Conversation's Direct field and
# Channel field ("general"), the composer ("Message...", a channel's "Message #<channel>..."), its send
# button (arrow.up.circle.fill), the gear (gearshape), Identity's Forget (its alert's Forget comes first)
# and Import, whose sheet's key field is the second text field (the chat list's search is the first).
SEND=arrow.up.circle.fill
compose() {   # compose <placeholder> <text>
  drive "[{\"op\":\"type\",\"type\":\"field\",\"placeholder\":\"$1\",\"text\":\"$2\"},{\"op\":\"tap\",\"type\":\"button\",\"label\":\"$SEND\"},{\"op\":\"sleep\",\"s\":2}]"
}
join() {      # join <channel name, its root left out>: from the chat list, its conversation opened
  drive "[{\"op\":\"tap\",\"type\":\"button\",\"label\":\"Add\",\"index\":0},{\"op\":\"tap\",\"type\":\"button\",\"label\":\"Channel\"},{\"op\":\"type\",\"type\":\"field\",\"placeholder\":\"general\",\"text\":\"$1\"},{\"op\":\"tap\",\"type\":\"button\",\"label\":\"Start\"},{\"op\":\"sleep\",\"s\":4}]"
}

# 1. Today's node chosen: judged of an old version, the default node used (and saved).
mark; start
check "today's node judged of an old version: the default node" 'waitfor "logged \"is of an old version: the default node\"" 90'
check "the hello at A" 'waitfor "logged \".RfedHello. 555b6730 .home.\"" 90'
# The app's LXMF address: the latest hello at A.
sleep 3; ME=$(sqlite3 "file:$RUN/new-node/rfed.db?mode=ro" "select lower(hex(address)) from devices order by hello desc limit 1")
echo "the app: $ME"

# 2. Chats both ways with the stock LXMF peer; the app's typed in the chat its contact link opens
#    (New Conversation's field: simctl openurl refuses an lxma:// link as an invalid URL).
echo "PROPAGATE $ME S8i_from_the_peer" > $RUN/peer/commands
check "the peer's chat received" 'waitfor "[ \$(stored ZMESSAGEENTITY S8i_from_the_peer) -ge 1 ]" 90'
PUB=$($PY -c "import RNS,sys; print(RNS.Identity.from_file(sys.argv[1]).get_public_key().hex())" $RUN/peer/identity)
drive "[{\"op\":\"tap\",\"type\":\"button\",\"label\":\"Add\",\"index\":0},{\"op\":\"type\",\"type\":\"field\",\"placeholder\":\"32-char hash or lxma:// URI…\",\"text\":\"lxma://$PEER:$PUB\"},{\"op\":\"tap\",\"type\":\"button\",\"label\":\"Start\"},{\"op\":\"sleep\",\"s\":3}]" > /dev/null
compose "Message..." S8i_first_from_iOS_peer_online
check "a chat to the peer, online" 'waitfor "grep -q S8i_first_from_iOS_peer_online $RUN/peer.log" 60'
echo QUIT > $RUN/peer/commands; sleep 4
mark; compose "Message..." S8i_second_from_iOS_peer_offline
# The peer comes back only once A holds the app's copy, because its one SYNC asks A once. Started at once,
# on 2026-11-29 it asked a second before the app's direct try gave up and its copy reached A, and missed it.
check "with the peer offline, the chat goes to A's propagation" 'waitfor "logged \"PROPAGATED held by propagation node\"" 120'
# The peer quits with os._exit, keeping nothing it learned: back, it takes what A holds for it on SYNC.
peer_start; waitfor '[ $(grep -c READY $RUN/peer.log) -ge 2 ]' 30 > /dev/null; echo SYNC > $RUN/peer/commands
check "the peer, back, gets it from A" 'waitfor "grep -q S8i_second_from_iOS_peer_offline $RUN/peer.log" 150'

# 3. A wake through the Apple bridge, its push in a file. The simulator does not run the notification
#    extension for a push handed over by simctl push (stage 7's ios_named.sh 4b), so the chat is taken at
#    the app's next start: its hello lists what LXMF holds for it.
# The peer, back, knows the app's key again from a message sent while the app runs (it answers the
# peer's path request); stopped, it could not.
echo "PROPAGATE $ME S8i_before_the_app_sleeps" > $RUN/peer/commands
waitfor 'grep -q "SENT [0-9a-f]* .S8i_before_the_app_sleeps" $RUN/peer.log' 60 > /dev/null
PUSHES=s4w/bridge/pushes; n0=$(wc -l < $PUSHES 2>/dev/null | tr -d ' '); n0=${n0:-0}
ios stop > /dev/null 2>&1; pkill -f "console.py $L" 2>/dev/null; sleep 3
echo "PROPAGATE $ME S8i_while_the_app_sleeps" > $RUN/peer/commands
check "A woke the app through the Apple bridge (a push in the file)" 'waitfor "[ \$(wc -l < $PUSHES | tr -d \" \") -gt $n0 ]" 120'
mark; start
check "the chat that woke it, in the app at its start" 'waitfor "[ \$(stored ZMESSAGEENTITY S8i_while_the_app_sleeps) -ge 1 ]" 90'

# 4. A channel: joined on the app's screen, subscribed by the device; posts both ways.
CHN=s8i$(date +%H%M%S)
CH=$($PY -c "import hashlib,RNS,sys; s=hashlib.sha256(sys.argv[1].encode()).digest(); print(RNS.Identity.from_bytes(s+s).hash.hex())" public.$CHN)
waitfor 'logged ".RfedHello. 555b6730 .home."' 90 > /dev/null; sleep 2
join $CHN > /dev/null
atA() { sqlite3 "file:$RUN/new-node/rfed.db?mode=ro" "select count(*) from subscriptions where lower(hex(device)) = '$ME' and lower(hex(channel)) = '$1'"; }
check "the app joined public.$CHN (its subscription at A)" 'waitfor "[ \"\$(atA $CH)\" = 1 ]" 60'
dev "SUB $CH 0"; sleep 3
dev "POST $CH S8i_from_the_device"
# The scripted device posts plain text, which Retichat does not read: what is checked is the push.
check "the device's post pushed to the app on its link" 'waitfor "logged \"/channel/delivery channel_hash=$CH\"" 60'
n1=$(devcount "channel/delivery")
compose "Message #public.$CHN..." S8i_post_from_iOS > /dev/null
check "the app's post reached the device" 'waitfor "[ \$(devcount \"channel/delivery\") -gt $n1 ]" 60'

# 5. A Distro: the device's, taken on the app's Identity screen (the app's own forgotten first, as a
#    user does there); the app's channel join goes as Distro Sync to the device.
dev DKEY; dev DREG
waitfor 'grep "^@@" $RUN/device.log | grep -q "\"key\""' 30 > /dev/null
KEY=$(grep "^@@" $RUN/device.log | grep -o '"key":"[0-9a-f]*"' | tail -1 | cut -d'"' -f4)
drive '[{"op":"tap","type":"nav","label":"Back"},{"op":"tap","type":"button","label":"gearshape"},{"op":"tap","type":"button","contains":"Identity"}]' > /dev/null
drive '[{"op":"tap","type":"button","label":"Forget","timeout":3},{"op":"sleep","s":1},{"op":"tap","type":"button","label":"Forget","index":0},{"op":"sleep","s":3}]' > /dev/null
mark
drive "[{\"op\":\"tap\",\"type\":\"button\",\"label\":\"Import\"},{\"op\":\"type\",\"type\":\"field\",\"index\":1,\"text\":\"$KEY\"},{\"op\":\"tap\",\"type\":\"nav\",\"label\":\"Import\"},{\"op\":\"sleep\",\"s\":3}]" > /dev/null
check "the app took the device's Distro" 'waitfor "logged \"Distro. registered with RFed\"" 90'
n2=$(devcount "lxmf/delivery")
CHN2=s8id$(date +%H%M%S)
drive '[{"op":"tap","type":"nav","label":"Settings"},{"op":"tap","type":"nav","label":"Back"}]' > /dev/null
join $CHN2 > /dev/null
check "the join went as Distro Sync, pushed to the device" 'waitfor "[ \$(devcount \"lxmf/delivery\") -gt $n2 ]" 90'

# The end: the app stopped, the peer, the device and the rig stopped.
stop_all
echo "$pass passed, $fail failed"
