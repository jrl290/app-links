#!/bin/zsh
# Put the Pixel 5's own app on 0.1.18 (James 2026-11-24: "Yes, update it"), as phone.sh would: its backup is
# taken first (W=~/Offline/apps-new-protocol/phone-018 phone.sh before), the radios are switched off before the
# package changes and it is shown that the phone has no network, so the new build's first process (if the
# install starts one) reaches nothing; the app is left stopped, every file of its data folder is compared with
# the backup, and the radios are put back as they were.
#   phone_update.sh <0.1.18 debug apk>
setopt nonomatch
D=0A011FDD400277; PKG=com.newendian.retichat
P=$HOME/Offline/apps-new-protocol/phone-018/phone-$D
APK=$1
a() { $HOME/Library/Android/sdk/platform-tools/adb -s $D "$@" < /dev/null; }
setting() { a shell settings get global $1 | tr -d '\r'; }
network() { a shell "dumpsys connectivity" 2>/dev/null | grep -m1 -i "Active default network" | tr -d '\r'; }
sums() { a shell "run-as $PKG find . -type f -exec md5sum {} +" | tr -d '\r' | sort -k2; }
[ -s $P/before.tar ] && [ -s $P/before.apk ] && [ -s $P/before.md5 ] && [ -s $P/radios ] || { echo "no backup in $P: nothing done"; exit 1; }
[ -s "$APK" ] || { echo "no apk at $APK"; exit 2; }
a shell am force-stop $PKG
a shell svc wifi disable; a shell svc bluetooth disable; a shell svc data disable
for i in 1 2 3 4 5 6 7 8 9 10; do network | grep -q "none" && break; sleep 1; done
echo "radios: airplane $(setting airplane_mode_on), wifi $(setting wifi_on), mobile data $(setting mobile_data), bluetooth $(setting bluetooth_on); $(network)"
network | grep -q "none" || { echo "the phone still has a network: nothing installed. Radios to be put back by hand from $P/radios"; exit 1; }
a install -r $APK 2>&1 | tail -1
echo "the app's process just after the install: '$(a shell pidof $PKG | tr -d '\r')'"
a shell am force-stop $PKG
a shell "dumpsys package $PKG" | grep -E "versionName=|versionCode=|lastUpdateTime=" | tr -d '\r' | sed 's/^ *//'
sums > $P/updated.md5
if diff $P/before.md5 $P/updated.md5 > $P/updated.diff; then echo "every file of the data folder is as in the backup: $(wc -l < $P/updated.md5 | tr -d ' ') files"
else echo "FILES DIFFER FROM THE BACKUP:"; head -20 $P/updated.diff; fi
read airplane wifi data bluetooth < $P/radios      # as phone.sh back: a radio that was on is switched on again
[ "$wifi" != 0 ] && [ "$(setting wifi_on)" = 0 ] && a shell svc wifi enable
[ "$bluetooth" != 0 ] && [ "$(setting bluetooth_on)" = 0 ] && a shell svc bluetooth enable
[ "$data" = 1 ] && [ "$(setting mobile_data)" != 1 ] && a shell svc data enable
for i in $(seq 1 20); do network | grep -q "none" || break; sleep 2; done
echo "radios now: airplane $(setting airplane_mode_on), wifi $(setting wifi_on), mobile data $(setting mobile_data), bluetooth $(setting bluetooth_on) (before: $(cat $P/radios)); $(network)"
echo "the app's process: '$(a shell pidof $PKG | tr -d '\r')' (left stopped)"
echo "package file md5: $(a shell md5sum $(a shell pm path $PKG | tr -d '\r' | sed 's/package://' | head -1) | cut -d' ' -f1); the apk's: $(md5 -q $APK)"
