#!/bin/zsh
# Stage 8 of app-links APPS-NEW-PROTOCOL-PLAN.md: stage 5's checks again, after what goes was deleted.
# The moved Android app on the M5's emulator (RFed-side-by-side, radios off, the hub through adb
# reverse) against stage 4's rig (s4w/Retichat-ios/tests/stage4/rig.sh: the hub, the new node A
# 555b6730, today's node b084e8dc, both test bridges, their pushes to files), with the stock LXMF peer
# and the scripted device of app-links (examples/rfed_device), both at A.
#   check5_android.sh        starts the rig, runs the checks, stops the rig
# On another device, such as the Pixel 5 that phone.sh has backed up and pointed (phone.sh before; APK=...
# phone.sh point 555b6730... 47305; this; phone.sh back):
#   DEV=<serial> W5=<phone.sh's folder> APPADDR=<the app's LXMF address> check5_android.sh
# Not here: the side-by-side run beside today's iOS app (posts and chats crossing today's node).
# The waits are bounds of this check, not of the app.
cd ~/Offline/apps-new-protocol
PY=~/Offline/Reticulum/.venv/bin/python; SDK=~/Library/Android/sdk; DEV=${DEV:-emulator-5580}; PKG=com.newendian.retichat
A=555b67301ca172f552768afb8c854654; OLD=b084e8dc090e0d5a05b0ee3262983253
APPADDR=${APPADDR:-d4db273983fb4935ef93dfdd0da61572}; PEER=02443728cb651c15bfbb70b66f747c3c
W5=${W5:-$PWD/s5-android}; mkdir -p $W5/logs; L=$W5/logs/android-app.log; APPS=~/Offline/Reticulum/RFed-python/tests/apps
a() { $SDK/platform-tools/adb -s $DEV "$@" < /dev/null; }
pass=0; fail=0
check() { if eval "$2"; then echo "$(date +%T) PASS $1"; pass=$((pass+1)); else echo "$(date +%T) FAIL $1"; fail=$((fail+1)); fi; }
waitfor() { local end=$((SECONDS+$2)); until eval "$1" || [ $SECONDS -ge $end ]; do sleep 2; done; eval "$1"; }
mark() { MARK=$(a shell "date '+%m-%d %H:%M:%S'" | tr -d '\r'); }   # the device's clock: its log's times are its own
logged() { awk -v t="$MARK" '($1" "$2) >= t' $L | grep -qE "$1"; }   # the log keeps every run: its date too
debug() { (export W=$W5 DEVICE=$DEV; cd $APPS && ./android.sh do distro "$@" > /dev/null 2>&1); }
start() { a shell am force-stop $PKG; sleep 1; (export W=$W5 DEVICE=$DEV LOG=$L; cd $APPS && ./android.sh start > /dev/null 2>&1); }
dev() { echo "$1" >> $RUN/device/commands; }
devcount() { grep -c "$1" $RUN/device.log; }

# The rig, the peer (02443728) and the scripted device, both at A, with the identities of stages 4 and 5.
RUN=$PWD/runs/stage8-s5-$(date +%H%M%S); echo $RUN > s4w/run.path
zsh s4w/Retichat-ios/tests/stage4/rig.sh start $RUN $PWD/s4w/ids/new-node $PWD/s4w/ids/old-node | grep -E "GONE|run" | head -3
mkdir -p $RUN/peer; cp runs/stage5-173611/peer/identity $RUN/peer/identity
peer_start() { (nohup $PY -u s4w/Retichat-ios/tests/stage4/lxmf_peer.py $RUN/peer 47305 $A >> $RUN/peer.log 2>&1 < /dev/null & echo $! > $RUN/peer.pid); }
peer_start
D=$RUN/device; mkdir -p $D/rns $D/state; : > $D/commands; cp runs/stage5-173611/device/state/identity $D/state/identity
printf '[reticulum]\n  enable_transport = No\n  share_instance = No\n  panic_on_interface_error = No\n  discover_interfaces = No\n  respond_to_probes = No\n[logging]\n  loglevel = 4\n[interfaces]\n  [[hub]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = 47305\n' > $D/rns/config
(nohup sh -c "tail -f $D/commands | $PWD/s4w/app-links/target/release/examples/rfed_device $D/rns $D/state $A" > $RUN/device.log 2>&1 < /dev/null & echo $! > $RUN/device.pid)
dev NODE; waitfor 'grep -q "\"event\":\"node\"" $RUN/device.log' 60 > /dev/null; dev "OPEN 1"
check "the scripted device's hello at A" 'waitfor "grep -q \"\\\"event\\\":\\\"hello\\\"\" $RUN/device.log" 40'

# 1. Pointed at today's node: judged of an old version, the default node used; the hello at A.
a shell am force-stop $PKG; sleep 1
a shell "run-as $PKG cat shared_prefs/user_prefs.xml" | tr -d '\r' > $RUN/prefs.xml
$PY - $RUN/prefs.xml $OLD <<'EOF'
import re, sys
path, old = sys.argv[1], sys.argv[2]
s = open(path).read()
s = re.sub(r'\s*<[a-z]+ name="rfed_backup_[a-z_]+"[^>]*(/>|>[^<]*</[a-z]+>)', '', s)   # no backup: this rig has one node
line = f'<string name="rfed_node_identity_hash">{old}</string>'
s = re.sub(r'<string name="rfed_node_identity_hash">[^<]*</string>|<string name="rfed_node_identity_hash" />', line, s) \
    if 'name="rfed_node_identity_hash"' in s else s.replace('</map>', f'    {line}\n</map>')
open(path, 'w').write(s)
EOF
$SDK/platform-tools/adb -s $DEV shell "run-as $PKG sh -c 'cat > shared_prefs/user_prefs.xml'" < $RUN/prefs.xml
mark; start
check "today's node judged of an old version: the default node" 'waitfor "logged \"is of an old version: the default node\"" 90'
check "the hello at A" 'waitfor "logged \"RfedHello: 555b6730 \\\\(home\\\\)\"" 90'

# 2. Chats both ways with the stock LXMF peer.
mark; echo "PROPAGATE $APPADDR S8_from_the_peer" > $RUN/peer/commands
check "the peer's chat received" 'waitfor "logged \"onMessageReceived.*S8_from_the_peer\"" 90'
debug --es op send --es to $PEER --es text S8_first_from_Android_peer_online
check "a chat to the peer, online" 'waitfor "grep -q S8_first_from_Android_peer_online $RUN/peer.log" 60'
echo QUIT > $RUN/peer/commands; sleep 4
mark; debug --es op send --es to $PEER --es text S8_second_from_Android_peer_offline
# Not "propagated copy" or "PROPAGATED uploading": the peer comes back only once A holds the copy, because
# its one SYNC asks A once (the iOS check, started before that, missed it on 2026-11-29).
check "with the peer offline, the chat goes to A's propagation" 'waitfor "logged \"PROPAGATED held by propagation node\"" 120'
# The peer quits with os._exit, keeping nothing it learned: back, it takes what A holds for it on SYNC.
peer_start; waitfor '[ $(grep -c READY $RUN/peer.log) -ge 2 ]' 30 > /dev/null; echo SYNC > $RUN/peer/commands
check "the peer, back, gets it from A" 'waitfor "grep -q S8_second_from_Android_peer_offline $RUN/peer.log" 120'

# 3. A wake through the FCM bridge, its push in a file; the wake handed to the app, the chat fetched.
# The peer, back, knows the app's key again from a message sent while the app runs (it answers the
# peer's path request); stopped, it could not.
echo "PROPAGATE $APPADDR S8_before_the_app_sleeps" > $RUN/peer/commands
waitfor 'grep -q "SENT [0-9a-f]* .S8_before_the_app_sleeps" $RUN/peer.log' 60 > /dev/null
PUSHES=s4w/fcm-bridge/pushes; n0=$(wc -l < $PUSHES 2>/dev/null | tr -d ' '); n0=${n0:-0}
a shell am force-stop $PKG; sleep 3
echo "PROPAGATE $APPADDR S8_while_the_app_sleeps" > $RUN/peer/commands
check "A woke the app through the FCM bridge (a push in the file)" 'waitfor "[ \$(wc -l < $PUSHES | tr -d \" \") -gt $n0 ]" 120'
WAKE=$($PY -c "import json,sys; p=json.loads(open(sys.argv[1]).readlines()[-1]); print(json.loads(p['body'])['message']['data']['wake'])" $PUSHES)
mark; a shell "am broadcast -f 0x20 -a $PKG.DEBUG_SIMULATE_FCM_WAKE -n $PKG/.debug.SimulateFcmWakeReceiver --es wake '$WAKE'" > /dev/null
check "the wake fetched the chat" 'waitfor "logged \"onMessageReceived.*S8_while_the_app_sleeps\"" 90'

# 4. A channel: joined by the app, subscribed by the device; posts both ways.
mark; start; waitfor 'logged "RfedHello: 555b6730 \\(home\\)"' 90 > /dev/null
CHN=public.s8$(date +%H%M%S)
CH=$($PY -c "import hashlib,RNS,sys; s=hashlib.sha256(sys.argv[1].encode()).digest(); print(RNS.Identity.from_bytes(s+s).hash.hex())" $CHN)
debug --es op channel_join --es name $CHN
check "the app joined $CHN" 'waitfor "logged \"Subscribed|subscribe.*$CH|channel_join\"" 60'
dev "SUB $CH 0"; sleep 3
dev "POST $CH S8_from_the_device"
# The scripted device posts plain text, which Retichat does not read: what is checked is the push.
check "the device's post pushed to the app" 'waitfor "logged \"dispatchInboundBlob channel=$CH\"" 60'
n1=$(devcount '"event":"push".*channel/delivery\|channel/delivery')
debug --es op channel_post --es name $CHN --es text S8_post_from_Android
check "the app's post reached the device" 'waitfor "[ \$(devcount \"channel/delivery\") -gt $n1 ]" 60'

# 5. A Distro: the device's, taken by the app; the app's channel join goes as Distro Sync to the device.
dev DKEY; dev DREG
waitfor 'grep "^@@" $RUN/device.log | grep -q "\"key\""' 30 > /dev/null
KEY=$(grep "^@@" $RUN/device.log | grep -o '"key":"[0-9a-f]*"' | tail -1 | cut -d'"' -f4)
mark; debug --es op import --es key $KEY --ez replace true
check "the app took the device's Distro" 'waitfor "logged \"import ->|distro loaded|Distro .*registered\"" 90'
n2=$(devcount "lxmf/delivery")
debug --es op channel_join --es name public.s8distro$(date +%H%M%S)
check "the join went as Distro Sync, pushed to the device" 'waitfor "[ \$(devcount \"lxmf/delivery\") -gt $n2 ]" 90'

# The end: the app stopped, the peer, the device and the rig stopped.
a shell am force-stop $PKG
echo QUIT > $RUN/peer/commands; dev QUIT; sleep 2
pkill -f "tail -f $D/commands"; pkill -f "examples/rfed_device $D"; kill $(cat $RUN/peer.pid) 2>/dev/null
zsh s4w/Retichat-ios/tests/stage4/rig.sh stop $RUN > /dev/null 2>&1
echo "$pass passed, $fail failed"
