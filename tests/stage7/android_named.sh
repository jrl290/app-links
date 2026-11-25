#!/bin/zsh
# The backup node the home node names (RFed.md §7.3, item 25; app-links APPS-NEW-PROTOCOL-PLAN.md §7),
# in the Android app, on the M5's emulator (RFed-side-by-side, radios off, the app reaching the hub by
# adb reverse) and stage 7's two-node rig: s7.sh start, then p_device.mjs as P at the backup node B.
#   android_named.sh <the app's LXMF address, 32 hex>
# Before the start the app's backup record is cleared from its settings file (the app stopped):
# Automatic backup node is on, the default, and no node is named. Home A names B, its one peer that
# takes backup; the app takes B and brings it in step. Then stage 7's run with that backup: home down,
# the backup serves, a wake through it, home back. The device's registration at B is read from B's
# store. The waits are bounds of this check, not of the app.
cd ~/Offline/apps-new-protocol
RUN=$(cat s7.path); B=$(cat $RUN/backup-node.hash); L=$RUN/emu.log; ME=$1
SDK=~/Library/Android/sdk; PKG=com.newendian.retichat; D=emulator-5580
CH=public.backup$(date +%H%M%S)
a() { $SDK/platform-tools/adb -s $D "$@" < /dev/null; }
pass=0; fail=0
check() { if eval "$2"; then echo "$(date +%T) PASS $1"; pass=$((pass+1)); else echo "$(date +%T) FAIL $1"; fail=$((fail+1)); fi; }
waitfor() { local end=$((SECONDS+$2)); until eval "$1" || [ $SECONDS -ge $end ]; do sleep 2; done; eval "$1"; }
mark() { MARK=$(a shell date +%H:%M:%S | tr -d '\r'); }   # the device's clock: its log's times are its own
logged() { awk -v t="$MARK" '$2 >= t' $L | grep -qE "$1"; }        # in the app's log since the last mark
show() { awk -v t="$MARK" '$2 >= t' $L | grep -E "RfedBackup|RfedHello|onMessageReceived|Channel post stored" | cut -c1-200 | sed 's/^/    /'; }
start() { a shell am force-stop $PKG; sleep 1; W=~/Offline/apps-new-protocol/s5-android DEVICE=$D LOG=$L zsh ~/Offline/Reticulum/RFed-python/tests/apps/android.sh start > /dev/null 2>&1; }
atB() { sqlite3 "file:$RUN/backup-node/rfed.db?mode=ro" "select active from devices where lower(hex(address)) = '$ME'"; }
debug() { a shell am broadcast -f 0x20 -a $PKG.DEBUG_DISTRO -n $PKG/.debug.DistroDebugReceiver "$@" > /dev/null; }

echo "app $ME; backup B $B"
# 0. The app stopped; its backup record cleared: automatic on, the default, and nothing named.
a shell am force-stop $PKG; sleep 1
a shell "run-as $PKG sed -i -e '/rfed_backup_/d' shared_prefs/user_prefs.xml"
check "nothing of the backup in the app's settings" '! a shell "run-as $PKG cat shared_prefs/user_prefs.xml" | grep -q rfed_backup_'
# 1. Home's hello; home asked, and B, the node it names, taken; a channel joined, so the backup is
#    brought in step; B holds the device silent.
mark; start
check "home's hello" 'waitfor "logged \"RfedHello: 555b6730 \\(home\\)\"" 90'
check "home named B, and the app took it" 'waitfor "logged \"the backup node home named: ${B:0:8}\"" 60'
mark; debug --es op channel_join --es name $CH
check "the backup brought in step after a channel joined" 'waitfor "logged \"RfedHello: ${B:0:8} \\(the backup, in step\\)\"" 60'
show
check "B: the device's registration is silent ($(atB))" '[ "$(atB)" = 0 ]'
echo "JOIN $CH" >> $RUN/P.commands; sleep 4

# 2. Home stopped; a post (P, at B) and a chat (the stock LXMF peer, at B) meanwhile.
zsh s7.sh home-stop; sleep 3
echo "POST $CH and-while-home-down" >> $RUN/P.commands
echo "PROPAGATE $ME and-chat-while-home-down" > $RUN/peer/commands
check "the peer's chat taken by B's LXMF" 'waitfor "grep -q \"SENT [0-9a-f]* .and-chat-while-home-down.\" $RUN/peer.log" 60'

# 3. A start with home down: home first, then the backup active with since; what arrived meanwhile.
mark; start
check "home cannot be linked: the backup activated" 'waitfor "logged \"RfedBackup.*(activated|is the node in use)\"" 150'
check "B: the device's registration is active ($(atB))" 'waitfor "[ \"\$(atB)\" = 1 ]" 20'
check "the post made while home was down, from B" 'waitfor "logged \"Channel post stored.*and-while-home-down\"" 60'
check "the chat sent while home was down, from B's LXMF (the owed fetch)" 'waitfor "logged \"onMessageReceived.*and-chat-while-home-down\"" 90'
show

# 4. A wake through B: the app stopped, a chat; B wakes it by its relay; the push's wake to the worker.
F=s4w/fcm-bridge/pushes; n0=$(wc -l < $F | tr -d ' ')
a shell am force-stop $PKG; sleep 3
echo "PROPAGATE $ME and-wake-from-the-backup" > $RUN/peer/commands
check "B woke the app through the bridge (a push in the file)" 'waitfor "[ \$(wc -l < $F | tr -d \" \") -gt $n0 ]" 120'
WAKE=$(tail -1 $F | ~/Offline/Reticulum/.venv/bin/python -c "import json,sys; p=json.loads(sys.stdin.read()); print(json.loads(p['body'])['message']['data']['wake'])")
mark; a shell "am broadcast -f 0x20 -a $PKG.DEBUG_SIMULATE_FCM_WAKE -n $PKG/.debug.SimulateFcmWakeReceiver --es wake '$WAKE'" > /dev/null
check "the wake fetched the chat at B" 'waitfor "logged \"onMessageReceived.*and-wake-from-the-backup\"" 90'
show

# 5. Home started again; the way back: on home's announce if the app still runs (from the wake), else
#    at a start: home first, then the backup made silent. Marked before home starts, to see either.
mark; zsh s7.sh home-start; sleep 6
start
check "back home: the backup silent again" 'waitfor "logged \"RfedBackup.*silent again\"" 300'
check "B: the device's registration is silent again ($(atB))" 'waitfor "[ \"\$(atB)\" = 0 ]" 20'
check "no contradicting line on the way back" '! logged "stays activated there"'
show

# 6. After: a post at B reaches the app through home (node peer sync B to A).
mark; echo "POST $CH and-after-back" >> $RUN/P.commands
check "P's post at B reached the app through home" 'waitfor "logged \"Channel post stored.*and-after-back\"" 90'
echo "$pass passed, $fail failed"
