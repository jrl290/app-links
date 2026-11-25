#!/bin/zsh
# The Pixel 5 check of stage 5 (app-links APPS-NEW-PROTOCOL-PLAN.md §4: "the Pixel 5 last (`phone.sh` puts it back)").
#   p5.sh start   the stage-4 rig with both test bridges (pushes to files), the stock LXMF peer, the scripted device
#   p5.sh stop    all of it
# Everything on 127.0.0.1; the phone reaches the hub alone, by adb's reverse forwarding of 47305 over USB
# (android.sh start), its radios off (phone.sh point).
cd ~/Offline/apps-new-protocol
PY=~/Offline/Reticulum/.venv/bin/python; NEW=555b67301ca172f552768afb8c854654
case $1 in
start)
  RUN=$PWD/runs/stage5p-$(date +%H%M%S); echo $RUN > p5.path
  zsh s4w/Retichat-ios/tests/stage4/rig.sh start $RUN $PWD/s4w/ids/new-node $PWD/s4w/ids/old-node
  mkdir -p $RUN/peer; cp runs/stage5-173611/peer/identity $RUN/peer/identity
  (nohup $PY -u s4w/Retichat-ios/tests/stage4/lxmf_peer.py $RUN/peer 47305 $NEW > $RUN/peer.log 2>&1 < /dev/null & echo $! > $RUN/peer.pid)
  D=$RUN/device; mkdir -p $D/state; touch $D/commands
  cp runs/stage5-173611/device/state/identity $D/state/identity
  mkdir -p $D/rns; printf '[reticulum]\n  enable_transport = No\n  share_instance = No\n  panic_on_interface_error = No\n  discover_interfaces = No\n  respond_to_probes = No\n[logging]\n  loglevel = 4\n[interfaces]\n  [[hub]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = 47305\n' > $D/rns/config
  (nohup sh -c "tail -f $D/commands | $PWD/s4w/app-links/target/release/examples/rfed_device $D/rns $D/state $NEW" > $RUN/device.log 2>&1 < /dev/null & echo $! > $RUN/device.pid)
  sleep 4
  for p in peer device; do printf '%-8s pid %s %s\n' $p $(cat $RUN/$p.pid) "$(kill -0 $(cat $RUN/$p.pid) 2>/dev/null && echo runs || echo GONE)"; done
  echo "fcm pushes so far: $(wc -l < s4w/fcm-bridge/pushes 2>/dev/null | tr -d ' ')"
  echo "run: $RUN"
  ;;
stop)
  RUN=$(cat p5.path)
  echo QUIT >> $RUN/device/commands 2>/dev/null; echo QUIT > $RUN/peer/commands 2>/dev/null & sleep 2
  pkill -f "tail -f $RUN/device/commands"; pkill -f "examples/rfed_device $RUN"
  for p in peer device; do [ -f $RUN/$p.pid ] && kill $(cat $RUN/$p.pid) 2>/dev/null && echo "stopped $p"; done
  zsh s4w/Retichat-ios/tests/stage4/rig.sh stop $RUN
  ;;
*) sed -n 2,6p $0 ;;
esac
