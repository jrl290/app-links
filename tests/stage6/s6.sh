#!/bin/zsh
# Stage 6 of app-links APPS-NEW-PROTOCOL-PLAN.md: the web client on a private network on the M5.
#   s6.sh start <web folder>   the rig (hub, the new node, today's node; no bridge: a browser has none),
#                              a private PHP node (php -S 127.0.0.1:8090, its own SQLite, made new each run),
#                              its gateway rnsd (PostInterface to the PHP node, TCP to the hub), the web
#                              client served on 127.0.0.1:8091, the stock LXMF peer, the scripted device
#   s6.sh stop                 all of it
# Everything on 127.0.0.1; no AutoInterface. The one other host is esm.sh, the CDN of the web
# client's importmap, from which the browser loads the page's pinned libraries, as deploy.sh's
# boot gate does; web_check.mjs blocks every other host and lists any it blocked.
#
# Run from the M5's ~/Offline/apps-new-protocol, this file at s6/s6.sh. Its folders there:
#   s6/php/src      Reticulum-post 7ccf66e's php/src, with a config.toml of its own:
#                   host_url = "http://127.0.0.1:8090"; [storage] backend = "sqlite",
#                   sqlite_path = <s6>/php/node.sqlite, log_path = <s6>/php/router.log
#   s6/gw/interfaces/PostInterface.py   Reticulum-post 7ccf66e's python/RNS/Interfaces/PostInterface.py
#   s4w/            the worktrees synced from the M1 (Retichat-ios for tests/stage4/rig.sh and
#                   lxmf_peer.py, app-links for examples/rfed_device built --release, Retichat-js)
#   runs/stage5-173611/{peer,device/state}/identity   the identities of stages 4 and 5
# The check itself: s6/web_check.mjs (beside this file in app-links tests/stage6).
cd ~/Offline/apps-new-protocol
S=$PWD/s6; PY=~/Offline/Reticulum/.venv/bin/python; RNSD=~/Offline/Reticulum/.venv/bin/rnsd; PHP=/opt/homebrew/bin/php
NEW=555b67301ca172f552768afb8c854654
case $1 in
start)
  WEB=$2; [ -f "$WEB/index.html" ] || { echo "usage: s6.sh start <folder with index.html>"; exit 2; }
  RUN=$PWD/runs/stage6-$(date +%H%M%S); echo $RUN > $S/run.path
  BRIDGE=/usr/bin/true FCM_BRIDGE=/usr/bin/true zsh s4w/Retichat-ios/tests/stage4/rig.sh start $RUN $PWD/s4w/ids/new-node $PWD/s4w/ids/old-node | grep -v GONE
  # The PHP node, new each run
  rm -f $S/php/node.sqlite*; (cd $S/php/src && $PHP index.php initialize > $RUN/php-init.log 2>&1); echo "php initialize: exit $?"
  (cd $S/php/src && nohup $PHP -S 127.0.0.1:8090 index.php > $RUN/php.log 2>&1 < /dev/null & echo $! > $RUN/php.pid)
  # Its gateway: a stock rnsd, transport on, the PostInterface to the PHP node and TCP to the hub
  cat > $S/gw/config <<CFG
[reticulum]
  enable_transport = Yes
  share_instance = No
  panic_on_interface_error = No
  discover_interfaces = No
  respond_to_probes = No
[logging]
  loglevel = 4
[interfaces]
  [[hub]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = 47305
  [[PHP node]]
    type = PostInterface
    enabled = Yes
    name = PHP node
    node_url = http://127.0.0.1:8090
    mode = gateway
    bitrate = 100000000
    mtu = 500
CFG
  (nohup $RNSD --config $S/gw > $RUN/gateway.log 2>&1 < /dev/null & echo $! > $RUN/gateway.pid)
  # The web client, served as files, its config.json naming the PHP node and the new node
  rm -rf $S/web; mkdir -p $S/web; rsync -a --exclude node_modules --exclude '*.test.mjs' "$WEB"/ $S/web/
  printf '{\n  "exchangeUrl": "http://127.0.0.1:8090",\n  "rfedNodeHash": "%s"\n}\n' $NEW > $S/web/config.json
  (nohup $PY -m http.server 8091 --bind 127.0.0.1 --directory $S/web > $RUN/web.log 2>&1 < /dev/null & echo $! > $RUN/web.pid)
  # The stock LXMF peer (the identity of stages 4 and 5) and the scripted device
  mkdir -p $RUN/peer; cp runs/stage5-173611/peer/identity $RUN/peer/identity
  (nohup $PY -u s4w/Retichat-ios/tests/stage4/lxmf_peer.py $RUN/peer 47305 $NEW > $RUN/peer.log 2>&1 < /dev/null & echo $! > $RUN/peer.pid)
  D=$RUN/device; mkdir -p $D/state; touch $D/commands
  [ -f runs/stage5-173611/device/state/identity ] && cp runs/stage5-173611/device/state/identity $D/state/identity
  mkdir -p $D/rns; printf '[reticulum]\n  enable_transport = No\n  share_instance = No\n  panic_on_interface_error = No\n  discover_interfaces = No\n  respond_to_probes = No\n[logging]\n  loglevel = 4\n[interfaces]\n  [[hub]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = 47305\n' > $D/rns/config
  (nohup sh -c "tail -f $D/commands | $PWD/s4w/app-links/target/release/examples/rfed_device $D/rns $D/state $NEW" > $RUN/device.log 2>&1 < /dev/null & echo $! > $RUN/device.pid)
  sleep 4
  for p in php gateway web peer device; do printf '%-8s pid %s %s\n' $p $(cat $RUN/$p.pid) "$(kill -0 $(cat $RUN/$p.pid) 2>/dev/null && echo runs || echo GONE)"; done
  /usr/bin/curl -s -m 3 -o /dev/null -w "php node /health: HTTP %{http_code}\n" http://127.0.0.1:8090/health
  /usr/bin/curl -s -m 3 -o /dev/null -w "web client index.html: HTTP %{http_code}\n" http://127.0.0.1:8091/index.html
  echo "run: $RUN"
  ;;
stop)
  RUN=$(cat $S/run.path)
  echo QUIT >> $RUN/device/commands 2>/dev/null; echo QUIT > $RUN/peer/commands 2>/dev/null & sleep 2
  pkill -f "tail -f $RUN/device/commands"; pkill -f "examples/rfed_device $RUN"
  for p in peer device web gateway php; do [ -f $RUN/$p.pid ] && kill $(cat $RUN/$p.pid) 2>/dev/null && echo "stopped $p"; done
  zsh s4w/Retichat-ios/tests/stage4/rig.sh stop $RUN
  ;;
*) sed -n 2,7p $0 ;;
esac
