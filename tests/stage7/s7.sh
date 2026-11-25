#!/bin/zsh
# Stage 7 of app-links APPS-NEW-PROTOCOL-PLAN.md: backup, with two new nodes on the M5.
#   s7.sh start        stage 4's rig (the hub, the home node A = the new node 555b6730, today's node, both
#                      test bridges, pushes to files), a second new node B that takes backups and lists A as
#                      its peer, and the stock LXMF peer and the scripted device, both at B
#   s7.sh web-start <web folder>   for the web client: the private PHP node, its gateway, the client served
#   s7.sh home-stop    stop A
#   s7.sh home-start   start A again, with its own settings and store
#   s7.sh stop         all of it
# Everything on 127.0.0.1; the bridges reach out only through a port where nothing listens (rig.sh).
# Run from the M5's ~/Offline/apps-new-protocol, this file at s7.sh; B's identity is made once, kept in
# s4w/ids/backup-node.
cd ~/Offline/apps-new-protocol
PY=~/Offline/Reticulum/.venv/bin/python; RFED_PY=~/Offline/Reticulum/RFed-python; PORT=47305
A=555b67301ca172f552768afb8c854654
IDS=$PWD/s4w/ids
alive() { kill -0 $(cat $1) 2>/dev/null && echo runs || echo GONE; }
case $1 in
start)
  RUN=$PWD/runs/stage7-$(date +%H%M%S); echo $RUN > s7.path
  zsh s4w/Retichat-ios/tests/stage4/rig.sh start $RUN $IDS/new-node $IDS/old-node
  [ -f $IDS/backup-node ] || $PY -c "import RNS,sys; RNS.Identity().to_file(sys.argv[1])" $IDS/backup-node
  B=$($PY -c "import RNS,sys; print(RNS.Identity.from_file(sys.argv[1]).hash.hex())" $IDS/backup-node)
  A_LINK=$($PY -c "import RNS,sys; print(RNS.Destination.hash(bytes.fromhex(sys.argv[1]),'rfed','link').hex())" $A)
  echo $B > $RUN/backup-node.hash
  mkdir -p $RUN/backup-node/rns; cp $IDS/backup-node $RUN/backup-node/identity
  printf '[reticulum]\n  enable_transport = No\n  share_instance = No\n  panic_on_interface_error = No\n  discover_interfaces = No\n  respond_to_probes = No\n[logging]\n  loglevel = 6\n[interfaces]\n  [[hub]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = %s\n' $PORT > $RUN/backup-node/rns/config
  printf '[node]\nname = backup-node\n\n[peering]\nstatic_peers = %s\nfrom_static_only = no\n' $A_LINK > $RUN/backup-node/config
  (cd $RFED_PY && nohup $PY -u -m rfed --config $RUN/backup-node --rnsconfig $RUN/backup-node/rns > $RUN/backup-node.log 2>&1 < /dev/null & echo $! > $RUN/backup-node.pid)
  # The stock LXMF peer and the scripted device, both at B: what reaches B while A is down.
  mkdir -p $RUN/peer; cp runs/stage5-173611/peer/identity $RUN/peer/identity
  (nohup $PY -u s4w/Retichat-ios/tests/stage4/lxmf_peer.py $RUN/peer $PORT $B > $RUN/peer.log 2>&1 < /dev/null & echo $! > $RUN/peer.pid)
  D=$RUN/device; mkdir -p $D/state $D/rns; touch $D/commands
  cp runs/stage5-173611/device/state/identity $D/state/identity
  cp $RUN/backup-node/rns/config $D/rns/config; sed -i '' 's/loglevel = 6/loglevel = 4/' $D/rns/config
  (nohup sh -c "tail -f $D/commands | $PWD/s4w/app-links/target/release/examples/rfed_device $D/rns $D/state $B" > $RUN/device.log 2>&1 < /dev/null & echo $! > $RUN/device.pid)
  sleep 6
  for p in backup-node peer device; do printf '%-11s pid %s %s\n' $p $(cat $RUN/$p.pid) $(alive $RUN/$p.pid); done
  echo "home A $A (link $A_LINK); backup B $B"
  grep -m1 "is up" $RUN/backup-node.log
  echo "run: $RUN"
  ;;
web-start)
  # For the web client: stage 6's private PHP node (new each run) and its gateway rnsd, and the client
  # served on 127.0.0.1:8091 with config.json naming the PHP node and A (s6.sh's setup, see its header).
  RUN=$(cat s7.path); WEB=$2; S=$PWD/s6; PHP=/opt/homebrew/bin/php; RNSD=~/Offline/Reticulum/.venv/bin/rnsd
  [ -f "$WEB/index.html" ] || { echo "usage: s7.sh web-start <folder with index.html>"; exit 2; }
  rm -f $S/php/node.sqlite*; (cd $S/php/src && $PHP index.php initialize > $RUN/php-init.log 2>&1); echo "php initialize: exit $?"
  (cd $S/php/src && nohup $PHP -S 127.0.0.1:8090 index.php > $RUN/php.log 2>&1 < /dev/null & echo $! > $RUN/php.pid)
  printf '[reticulum]\n  enable_transport = Yes\n  share_instance = No\n  panic_on_interface_error = No\n  discover_interfaces = No\n  respond_to_probes = No\n[logging]\n  loglevel = 4\n[interfaces]\n  [[hub]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = %s\n  [[PHP node]]\n    type = PostInterface\n    enabled = Yes\n    name = PHP node\n    node_url = http://127.0.0.1:8090\n    mode = gateway\n    bitrate = 100000000\n    mtu = 500\n' $PORT > $S/gw/config
  (nohup $RNSD --config $S/gw > $RUN/gateway.log 2>&1 < /dev/null & echo $! > $RUN/gateway.pid)
  rm -rf $S/web; mkdir -p $S/web; rsync -a --exclude node_modules --exclude '*.test.mjs' "$WEB"/ $S/web/
  printf '{\n  "exchangeUrl": "http://127.0.0.1:8090",\n  "rfedNodeHash": "%s"\n}\n' $A > $S/web/config.json
  (nohup $PY -m http.server 8091 --bind 127.0.0.1 --directory $S/web > $RUN/web.log 2>&1 < /dev/null & echo $! > $RUN/web.pid)
  sleep 4
  for p in php gateway web; do printf '%-8s pid %s %s\n' $p $(cat $RUN/$p.pid) $(alive $RUN/$p.pid); done
  /usr/bin/curl -s -m 3 -o /dev/null -w "php node /health: HTTP %{http_code}\n" http://127.0.0.1:8090/health
  # A and B announced before this gateway was up, so the gateway would learn their addresses only by
  # path requests, and stock RNS 1.5.2 can answer one with a path through an instance that forwards
  # nothing (in-flight path requests batched in every instance, transport or not: Transport.py
  # 1862-1880 and 2430-2455). Link requests sent that way are lost until the node announces again
  # (stage 8's first run). So both start again here, and their own announces reach the gateway: A
  # first, then B once A is up, so that A hears B's announce (A knows B only by it, and names it then).
  kill $(cat $RUN/new-node.pid) $(cat $RUN/backup-node.pid); sleep 2
  ups=$(grep -c "RFed node <.*> is up" $RUN/new-node.log)
  (cd $RFED_PY && nohup $PY -u -m rfed --config $RUN/new-node --rnsconfig $RUN/new-node/rns >> $RUN/new-node.log 2>&1 < /dev/null & echo $! > $RUN/new-node.pid)
  for i in {1..30}; do [ $(grep -c "RFed node <.*> is up" $RUN/new-node.log) -gt $ups ] && break; sleep 1; done; sleep 2
  (cd $RFED_PY && nohup $PY -u -m rfed --config $RUN/backup-node --rnsconfig $RUN/backup-node/rns >> $RUN/backup-node.log 2>&1 < /dev/null & echo $! > $RUN/backup-node.pid)
  sleep 4
  for p in new-node backup-node; do printf '%-12s pid %s %s, started again after the gateway\n' $p $(cat $RUN/$p.pid) $(alive $RUN/$p.pid); done
  ;;
home-stop)
  RUN=$(cat s7.path); kill $(cat $RUN/new-node.pid) && echo "stopped the home node A at $(date +%T)"
  ;;
home-start)
  RUN=$(cat s7.path)
  (cd $RFED_PY && nohup $PY -u -m rfed --config $RUN/new-node --rnsconfig $RUN/new-node/rns >> $RUN/new-node.log 2>&1 < /dev/null & echo $! > $RUN/new-node.pid)
  sleep 4; echo "the home node A: pid $(cat $RUN/new-node.pid) $(alive $RUN/new-node.pid), started at $(date +%T)"
  ;;
stop)
  RUN=$(cat s7.path)
  echo QUIT >> $RUN/device/commands 2>/dev/null; echo QUIT > $RUN/peer/commands 2>/dev/null & sleep 2
  pkill -f "tail -f $RUN/device/commands"; pkill -f "examples/rfed_device $RUN"
  for p in P peer device backup-node web gateway php; do [ -f $RUN/$p.pid ] && kill $(cat $RUN/$p.pid) 2>/dev/null && echo "stopped $p"; done
  zsh s4w/Retichat-ios/tests/stage4/rig.sh stop $RUN
  ;;
*) sed -n 2,11p $0 ;;
esac
