# Moving the apps to the new RFed protocol: the plan

> **See [DESIGN_PRINCIPLES.md](../DESIGN_PRINCIPLES.md) — must be considered on every reply.**

James, 2026-11-24: "Start moving the apps to the new protocol". The new
protocol is the draft standard `RFed-spec-next/RFed.md`, version 3 (branch
`next-protocol`, 2a2cf46), called "the standard" below, with its section
numbers. Today's protocol is RFed-rust `SPEC.md` with RFed-spec's `Link.md`,
`Channel.md` and `Notify.md`.

What moves: the three Retichat clients (iOS, Android, web) and the shared
Rust that both phones compile (app-links, through `rust/retichat-ffi` and
`rust/retichat-jni`). The work is on branch `apps-new-protocol` in six repos
(Retichat-ios, Retichat-android, Retichat-js, app-links, LXMF-rust,
Reticulum-rust), in worktrees side by side in
`~/Offline/Reticulum/apps-new-protocol/`, so that the apps' relative paths to
the Rust resolve inside that folder. Nothing is pushed or merged.

A moved app uses only version-3 nodes, and an old app only old-version nodes
(§11). So no moved app can be released before a version-3 node runs in
production. James has not scheduled that deploy.

## 1. Where the new code goes

- **The phones: once, in app-links.** A new module, `app-links/src/rfed.rs`,
  holds the device side of the standard: the node's announce, the data of
  every request and the form of every answer, the two pushes, the held link
  that says hello, the post stamp, and later the wake and the Distro Sync
  message. Both phones call it through retichat-ffi and retichat-jni. Today
  the same forms are written twice, in Swift and again in Kotlin (RfedLink,
  RfedChannelClient, RfedDistroClient, RfedNotifyRegistrar, MeshWake and the
  token registrars: about 5,000 lines of Swift and 3,700 of Kotlin), with the
  msgpack built byte by byte. The apps keep their stores, their screens and
  the choices only they can make: which channels, which Distro, when to link.
- **The web: in Retichat-js.** It has its own Reticulum stack (`lib/rns/`), so
  it gets its own module of the new forms.
- **Nothing new in the ports.** No RFed code goes into LXMF-rust or
  Reticulum-rust (James, 11-17). Stamps are made with the stamper as it is,
  `reticulum_rust::lxstamper`, our port of LXMF's `LXStamper`. Two RFed
  pieces already inside LXMF-rust are overlap that the moved apps stop
  using, to be moved out later and not grown: the Distro code (the Distro
  Sync proof in an upload, Distro wrap and unwrap) and the RFed carrier of
  LXMF propagation with its reading of the node's announce
  (`recall_rfed_node_announce`).

## 2. What the standard asks of a device, and what changes

"Shared Rust" is app-links; "phones" is the same change in iOS and Android,
whose RFed files are a port of each other.

### §2 Which node

The standard: use only a node whose `rfed.link` announce says version 3,
`[name, cost, 3, backup]`. The cost of a post is read there.

- Shared Rust: reads that announce; tells whether the node may be used.
- Phones: `RfedLink.protocolVersion` (LXMF-rust's reading of today's
  announce) gives way to the shared reading. A node of another version is
  not used: nothing is sent to it. The default node changes (question 1).
- Web: today it reads only the `lxmf.propagation` announce; it also reads the
  `rfed.link` announce, for the version and the cost of a post.

### §3.1 The link: identify, then hello

The standard: one link to the node's `rfed.link`; Reticulum's identify; then
`/hello`, and nothing else until it is answered. `no_identity` closes the
link. Until the hello is answered `true`, the node refuses everything else
with `no_hello`.

- Shared Rust: the held link gets a hello. Today it identifies before it
  reports the link ACTIVE, so that no request can go first. Now it identifies,
  sends `/hello`, and reports ACTIVE only once the answer is `[true, ...]`.
  A refused hello closes the link and reports its reason. No request of the
  apps can then go before the hello, by construction, as with identify today.
- Phones: `RfedLink.ensure` sets up the hello. The binders that run on each
  new link (`/channel/stream/open`, `/propagation/stream/open`) go: the hello
  makes the link the device's link for everything.
- Web: `_onRfedLinkEstablished` identifies, says hello, then goes on;
  `_bindRfedLinkForDistroPush` goes.

### §3.2 The hello's answer

The standard: six positions: the device's channels with their wake flags, its
Distro Addresses with whether the node holds the announce, its relays, how
many items wait under each channel or Distro, how many LXMF messages are held
for it, and a VIP's own post cost. The device sends only the differences,
pulls what waits, and fetches from LXMF when the fifth is not zero.

- Shared Rust: reads the answer, and gives the differences between it and
  what the app keeps, so that both phones do the same.
- Phones and web: at each hello, from their own stores: subscribe what the
  node has lost, unsubscribe what they no longer want, then pull what waits,
  in RfedCollect's order (Distro, LXMF, then channels). Today every channel is
  subscribed again at every start.

### §3.3 Answers

The standard: every answer is `[true, ...]` or `[false, reason]`, the reason a
string. Today the answers are bare `true` or `false`, `[true, cost]`, bare
numbers (`0xF0` to `0xF5`) or a byte code, depending on the request.

- Shared Rust: one reading of every answer, with the refusals named.
- Phones and web: each caller acts on the reason.

### §3.4 Pushes on the link

The standard: `/channel/delivery` with `[channel, post]`, and `/lxmf/delivery`
with one LXMF message, each answered `[true]`. Anything else counts as not
delivered. An item can come twice; a device knows it by its hash.

- Shared Rust: reads the two pushes. The held link answers a push `[true]`, or
  `[false, "failed"]` when the app could not keep it. Today it answers the
  bare msgpack `true`, which a version-3 node counts as not delivered.
- Phones and web: the `/delivery` and `/notify` pushes go; `/channel/delivery`
  takes the new array. Posts are already told apart by their content.

### §3.5 Pulls

The standard: `/channel/pull` with a channel answers
`[true, [post, ...], more]`; `/distro/pull` with `nil` answers
`[true, [message, ...], more]`, each message starting with its Distro Address.
A page that holds anything comes as a Resource.

- Shared Rust: reads the pages; the caller pulls again while `more` is true.
- Phones: RfedChannelClient's pull (today `[[[hash, post], ...], more]`),
  RfedDistroClient's pull, and the iOS notification extension's two pulls.
- Web: `_pullDistroMessages` and the channel's "load more".

### §3.6 Forget me

The standard: `/forget` at a node the device gives up, and at each node when
the identity is removed from the app.

- Shared Rust: the form.
- Phones and web: sent when the user changes node or removes the identity.
  It takes the place of `/notify/clear`.

### §4 Channels

The standard: `/channel/subscribe` `[channel, wake]`, the wake flag being
"wake me for a post I could not be given live"; `/channel/unsubscribe`
`channel`; `/channel/publish` `[channel, post, stamp or nil]`, stamped at the
announced cost over SHA-256 of channel and post with 16 rounds, and after a
`stamp_invalid` the device asks the network for the node's announce before it
stamps another post; `/channel/pull`.

- Shared Rust: the forms and the post's stamp.
- Phones: RfedChannelClient sends no signed payload and no channel name; the
  wake flag is the channel's push setting, in place of a `/notify/register` row
  for each channel; the cost comes from the announce, not from the answer to
  subscribe; `/channel/stream/open` goes.
- Web: `channel_publish.js` sends the array, stamped from the announce.

### §5 Distros

The standard: `/distro/register` `[Distro public key, the Distro identity's
signature over the device's 64-byte public key]`, for the caller only;
`/distro/unregister` `Distro Address`; `/distro/announce` `[announce data,
ratchet]`, handed in after registering when the node holds none, whenever its
app_data changes, and at a hello a day or more after the last one;
`/distro/pull`; and Distro Sync by `/distro/sync`: the 16 bytes
`rfed.distro.sync`, the LXMF message for the Distro, and LXMF's propagation
stamp over both, at the node's LXMF cost less LXMF's flexibility.

- Shared Rust: the forms, the Distro's announce data, the Distro Sync message
  and its stamp.
- Phones: RfedDistroClient and the Distro outbox. What a device owes its
  Distro (DESIGN_PRINCIPLES §3, the decided exception) goes by `/distro/sync`
  and is proved by its `[true]`, in place of an LXMF upload carrying the
  Distro Sync proof. `/distro/list` goes. The announce is handed in by the
  three rules, not at every start.
- Web: `distro_sync.js` likewise.
- Unchanged, because the node never reads them: what a Distro Sync message
  holds, the Distro List, groups, and offline use of a Distro with its own
  addresses (`rfed.distro.direct.<random>`).

### §6 Wakes

The standard: the device makes an **alias**, an identity for wakes only, and
keeps it; its wake address is `rfed.notify` under the alias.
`/notify/register` `[alias public key, bridge]` registers a relay: the push
bridge's `rfed.push` address, or `nil` where the device hosts its wake
address. The same relays go to the backup node. At the bridge: a link to
`rfed.push`, identified with the alias, then `/register` `[token,
environment]` (Apple: `"sandbox"` or `"production"`; Google: `nil`), and
`/unregister` `nil`. A push carries `id` (32 hex) and `wake` (base64): the
wake encrypted to the alias, which opens to `[node, message, channel]`. If
`node` is the device's home or backup node, the device links there, says hello
and pulls; any other wake it ignores. One notification for one `id`. A device
hosts its wake address when a mesh radio is set up, or when its connection to
the node is a low data rate one (the link's round trip over 1 second): it
announces it there when it has not in the last day, and proves every packet
that reaches it.

- Shared Rust: the alias, its wake address, opening and reading a wake, the
  bridge's two requests; the wake address hosted by app-links' held addresses,
  proving all.
- iOS: ApnsTokenRegistrar (today a map sent to `apns.register`) registers on a
  link to `rfed.push`; the notification extension reads `rfed.wake`, opens it
  with the alias it shares with the app, then links, says hello and pulls;
  MeshWake hosts the alias's address, not one under the device's own
  identity, and also on a low data rate connection; ApnsBridgeHashes holds one
  `rfed.push` address.
- Android: FcmTokenRegistrar, RetichatFcmService and WakeWorker (data fields
  `id` and `wake`), MeshWake, FcmBridgeHashes.
- Web: nothing. A browser has no bridge and hosts no wake address; with no
  relay it is never woken (§6.1) and gets what waits at its next hello, as a
  closed tab does today.

### §7 Backup

The standard: a silent registration at a second node (the nearest whose
announce says `backup`, or the user's choice), kept in step with the home
node's lists; activated with `since` when the app cannot link to its home
node; silent again when home is back; `/forget` at a node given up.

- Shared Rust: the hello's `[active, since]`. Nothing else new.
- Phones and web: new in each app: the backup node in settings, the second
  link when registrations change, the switch over and back.

How each client does it (stage 7). The words are the standard's §7.3; this
says where the clients keep what and which events drive it. No timer, no
retry: each step follows an event, and a step that fails waits for the next
event.

- Kept across restarts: backup on or off (on by default); "Automatic backup
  node" on or off (on by default); the user's backup node, if one was
  chosen; the node home named, once taken; whether the backup is activated;
  when the device last heard from its home node (the last answer or push on
  its link there); and what was last brought to the backup (its lists and
  the time of that hello).
- The backup node (RFed.md item 25; James, 2026-11-25: "Have the phone query
  the RFed node for a backup node. It gets set on the phone automatically.
  User gets a setting that enables automatic backup node", which the
  standard reads for every device): with "Automatic backup node" on, the node
  home names when asked with `/backup` (data nil, the answer `[true, bin(16)
  link address or nil]`); with it off, the node the user enters, or none.
  Never home; none while backup is off. Home is asked, with automatic on and
  no node named, at the first hello home accepts after a start (a connection
  on the web), after the user changes home, and after the user switches
  automatic on; after a `nil` it is asked again at the next start. The node
  named is taken once Reticulum holds its announce, at once or from the path
  response asked for (app-links `backup_named` on the phones), when it is of
  version 3, takes backups, is not home and did not answer `no_backup` in
  this run; then it is brought in step at once. It is kept until the user
  changes home or the backup, or it answers `no_backup`. The phones could
  not pick from announces: their Reticulum drops the announces they did not
  ask for.
- In step: after the run that follows a hello at home, and after any change
  to the device's own registrations (a channel joined or left, the Distro
  registered or removed, a relay added or taken off), when the lists differ
  from what was last brought to the backup, or that hello is a day old or
  more. The app links to the backup with a silent hello (active while the
  backup is activated), sends the same differences as after a hello at home
  (channels with their wake flags, the Distro and its announce by §5.2's
  rules, the relays), pulls nothing, and closes the link. One run at a
  time; a change during a run asks for one more after it. Home and backup
  hold the same relays.
- Over: at a start or a wake, the app links home, as today. If that link
  cannot be made (it never comes up, or closes before the hello is
  answered) and a backup is known, home is down as the app sees it. The
  app then links to the backup with an active hello and `since`, the seconds
  since it last heard from home. It records the backup as activated, and
  runs the whole run after a hello there. A refused hello at home is an
  answer, not a home that is down.
- While the backup is activated, it is the node in use: posts, Distro Sync,
  registrations, LXMF (the carrier and `/get`) and wakes naming it go there.
  The app links home again at each start, each wake, and each time it hears
  the home node's announce.
- Back: at the first hello home answers while the backup is activated, the
  app links to the backup with a silent hello, pulls what that answer lists
  as waiting, closes the link, and records the backup as silent. Saying the
  silent hello first leaves nothing queued at the backup.
- Wakes: a wake may name home or the backup. One naming the backup links
  there with an active hello.
- Giving up a node (another home or backup chosen, backup switched off, or
  `no_backup`): link there with a hello, active or silent as it was there,
  pull what waits, then `/forget`, also when the hello was refused. Today's
  change of home sends `/forget` without the pull; the pull is added. When
  the identity is removed: `/forget` at home and at the backup, and
  `/unregister` at each bridge.
- Settings, on the three: under the RFed node, a Backup node switch (on),
  and an "Automatic backup node" switch (on), which shows the node home
  named; off, the Backup RFed node field (empty: no backup node). A line
  says which node is in use while the backup is activated.

### §8 LXMF propagation

The standard: on the link, `/propagation/upload` `[timebase, [message]]`
answered `[true]` or `[false, reason]`, and `/propagation/get` as LXMF's
`/get`; LXMF's cost and limit are read from the node's `lxmf.propagation`
announce. Any LXMF client may also use `lxmf.propagation` itself.

- Today the router's propagation goes on rfed.link through the RFed carrier
  inside LXMF-rust, and the Distro Sync proof rides in the upload. James
  (answer 3): the phones keep the one link.
- Shared Rust: the RFed carrier: the upload on `/propagation/upload`, read
  `[true]` or `[false, reason]`, and the router's get on `/propagation/get`,
  handed back as LXMF answered it.
- LXMF-rust: the router keeps a hook through which it hands its upload and its
  get to the app's link, in LXMF's own terms; the RFed carrier, the reading of
  today's node announce and their FFI leave the port.
- Web: `/propagation/stream/open` goes; `/get` and the upload stay.

### §10 Renewal

A hello renews everything the device has at that node, and nothing else does.
A device that keeps one link open for weeks says hello on it again before 30
days are over.

- Shared Rust: a hello on each new link, and on request on a held link.
- Phones: no timer. When the held link's last hello is a day old or more,
  the app's next request on it goes after a new hello.

### §11 The move itself

- Only version-3 nodes (§2 above).
- The old push token is removed at the bridge in the old form (a map
  `{subscriber_hash: Device Address}` to `apns.unregister` or
  `fcm.unregister`) before the token is registered in the new form. The
  bridge will prove it (answer 4).
- The old node is told once to forget the device (answer 5).

## 3. What of today's protocol goes

From the three clients, once all three have moved (the last stage deletes it;
it is not kept beside the new code):

- **Addresses:** the device's inbox `rfed.delivery` (the web announces one),
  `rfed.notify` under the device's own identity, and the bridges' old
  addresses `apns.register`, `apns.relay`, `fcm.register`, `fcm.relay` (the
  old removal address is used once, §11).
- **Requests:** `/channel/stream/open`, `/propagation/stream/open`,
  `/distro/list`, `/notify/clear`, the three forms of `/notify/register` with
  a hex relay and a row for each channel, the signed payload `[value, public
  key, signature]`, the Distro Sync proof as an upload's third element, and
  posts as bare packets.
- **Pushes:** `/delivery` and `/notify`.
- **Answers:** bare `true` and `false`, `[true, cost]`, the byte codes.
- **Wakes:** the map `{receiver, channel, message}`, and the push's `rfed`
  fields `receiver`, `channel` and `message` in hex.
- **In LXMF-rust**, no longer called by the moved apps: the reading of
  today's node announce and, by question 3, the RFed carrier; the Distro Sync
  proof. Listed for moving out of the port.

## 4. Stages

Each stage is built on the branch, committed, unit-tested, and run on the M5
against the new node (`RFed-python`) on a private network on 127.0.0.1.

1. **The link, in the shared Rust.** `rfed.rs`: the node's announce; the data
   and answer of every request a device makes; the two pushes, answered
   `[true]`; the post's stamp. The held link says hello after identify and is
   ACTIVE only on `[true, ...]`. Checks: unit tests; a scripted device in Rust
   (`examples/rfed_device.rs`) against the new node on the M5, two devices:
   hello and its lists, subscribe, posts with no cost and with one, a live
   push to both devices, a post that waits and is pulled, Distro registration,
   a relay, forget; and the version check against an old-version announce.
   No app changes.
2. **Distros, wakes and LXMF, in the shared Rust.** The alias, opening a wake,
   the bridge's requests, the device's own wake address; the Distro's
   announce, its pull and Distro Sync; the phones' LXMF on the one link
   (answer 3): the RFed carrier in app-links, and the router's hook in
   LXMF-rust in LXMF's own terms. Checks: unit tests; the scripted device
   against the new node and the bridges of `push-new-form` with pushes written
   to a file, not sent: a wake through a bridge, one straight to the device, a
   Distro message and a Distro Sync message between two devices, an LXMF
   message uploaded on the link, pushed live, and collected with the get.
3. **The phones' bindings.** One set of calls in retichat-ffi and
   retichat-jni over stages 1 and 2. Among them the router's carrier: a
   `PropagationCarrier` built from `rfed::carry_upload` and `rfed::carry_get`
   (outcomes through `UploadOutcome::in_lxmf_terms`), set with
   `LxmfClient::set_propagation_carrier` once the held link to a version-3
   node is set up. Checks: unit tests; the router driven end to end through
   the carrier against the new node; compile-only builds for an iOS device
   and for Android.
4. **iOS moves.** RfedLink, RfedChannelClient, RfedDistroClient,
   RfedNotifyRegistrar, RfedCollect, MeshWake, ApnsTokenRegistrar, the
   notification extension; the default node, kept in one place (answer 1);
   the switch from an old-version node to the default, told to the user
   (answer 2); the old token's removal, proved by the bridge, before the new
   registration (answer 4); the old node told once to forget the device
   (answer 5). Checks: the moved app in a
   simulator on the M5 against the new node: channels, a Distro with a
   scripted second device, a wake through the bridge into a file, chats both
   ways; then beside today's node and today's app (the side-by-side rig of
   11-23): posts, Distro messages and chats cross.
5. **Android moves.** The same in Kotlin. Checks: the emulator on the M5, the
   same list; the Pixel 5 last (`phone.sh` puts it back).
6. **The web moves.** Checks: `npm test`; a browser on the M5 against the new
   node through a PHP node on 127.0.0.1 (a private PHP node and its rnsd are
   set up for this stage).
7. **Backup** in all three. Checks: two new nodes on the M5, the home node
   stopped and started again.
8. **What goes is deleted**, and the overlap in LXMF-rust is listed for moving
   out. Checks: every stage's checks again.

## 5. What the update does to someone who updates

- **Their node.** The moved app uses only a version-3 node, so it is released
  only once one runs in production: the new node beside today's on the NAS
  (answer 1). A user whose chosen node is of the old version is moved to the
  default node and told so (answer 2).
- **What waits for them at the old node.** The moved app does not speak to
  the old node again. Posts and Distro messages there reach the new node by
  the transition sync, where the new node lists the old one in its settings
  (§11 item 3): it fetches all the old node holds for its devices' channels
  and Distros, up to 30 days back, and hands it to the device. So nothing is
  missed, and posts they already had may come again; the app shows each once.
  LXMF messages for their Device Address in the old node's store reach the
  new node by LXMF's own sync between the two nodes (§11: the new node takes
  stamps of 8). So nothing is lost if the production setup lists the old node
  at the new one and the two LXMF nodes peer. The app tells the old node once
  to forget the device, at the first start after the update (answer 5).
- **Their old push token.** Removed at the bridge in the old form, then
  registered in the new form under the alias's wake address (§11, §6.4). From
  then on the bridge drops the old node's wakes for that device, and the new
  node wakes it.
- **Their Distros.** The Distro Identity and the Distro List do not change. At
  the first hello the app registers under the Distro at the new node and hands
  in a fresh announce of the Distro Address. A Distro whose other devices are
  not updated yet keeps working across the two nodes by the transition sync
  (the side-by-side test of 11-23/24 crossed Distro messages both ways). Their
  Distro Sync reaches an old app as an ordinary message to the Distro (an
  old-version node is handed it without its mark), and the old app reads it
  as it does today.
- **Their channels.** Subscribed at the new node at the first hello, each
  with its wake flag from the channel's push setting. Posts cross between the
  two nodes by the transition sync.
- **Chats, Groups, names, photos and reactions** do not change: they are LXMF
  and rules between clients.

## 6. James's answers

James answered all five on 2026-11-24 (in the Retichat Master Session), and
two more the same day; the quoted words are the options he chose.

1. **The default node: "Yes, default to a new node beside today's".** The
   moved apps default to a new-version node run beside today's node on the
   NAS, under an identity of its own; each node lists the other for the
   transition. That node is not deployed yet (James schedules it). Until then
   the default stays in the one place the app takes it from, and the test
   node stands in. Stage 4 on.
2. **A chosen node of the old version: "Use the default".** When the node a
   user chose announces an old version, the moved app switches to its default
   node and tells the user it did. Stage 4 on.
3. **Where a phone's LXMF messages go: "Keep the one link".** The phones send
   and collect their LXMF messages on the one RFed link, with §8's answers.
   The carrier moves out of LXMF-rust into app-links, and what stays in
   LXMF-rust carries no RFed names or forms. Part of stage 2.
4. **The old push token: "Bridge confirms it".** The bridges' old removal
   addresses (`apns.unregister`, `fcm.unregister`) will prove what they take
   (the standard's line and the bridges' change are the standard session's).
   The app sends the removal, and a missing proof is logged and acted on as an
   event. On a missing proof James answered "Yes, at next start": the removal
   goes again at the app's next start, never on a timer, and the new form
   waits for its proof. Built in stage 4. On a removal not proved at that
   second start either he answered "Yes, register anyway" (2026-11-24, after
   stage 5): it is not sent again, and the token goes in the new form all the
   same, so that a phone that could not reach the bridge at both starts still
   gets pushes. Built in both apps after stage 5.
5. **The old node's records: "Tell it once".** On the first start after the
   update, the moved app tells its old node once to forget it, with today's
   request kept for just that. Stage 4 on.
6. **The stamp of a phone's LXMF upload.** "You can put the stock LXMF
   default to the LXMF default. I want to keep our RFed node at 8. Retichat
   makes heavy use of RFed. I want to provide a good experience while I'm
   trying to increase adoption". Read as: LXMF's cost stays 16 for any LXMF
   app, and a device of the standard stamps an upload on the link at the
   announced cost less the announced flexibility, 8 (the standard, b8535b5,
   item 24; RFed-python f401bd6 sets the flexibility). Built: the hook takes
   the cost from the carrier (LXMF-rust a2bbad3), and the app hands its router
   the carrier at that cost once LXMF's announce at the node is heard.

## 7. Points the standard left open, settled

The three points raised from stage 1 are settled in the standard at
`b721056` (2026-11-24, with James's answers):

1. A device refuses a push with the node's own reasons: `failed` when it
   cannot keep the item, `invalid` when the data is not the standard's form
   (§3.4). Built: `rfed::answer_push`.
2. The hello's lists 1 and 2, or the device's own record, tell which pull an
   entry of list 4 takes; an entry in neither is left over and expires
   (§3.2). Built: `AfterHello` goes by the device's own record.
3. The bridges' old removal address proves each removal, and the app
   registers in the new form only once its removal is proved (§11, item 20).
   The standard has an unproved removal sent again at the next start (item
   23), James's answer to the question of the second send. Built in stage 4.
   After a second unproved removal the token goes in the new form anyway
   (James, "Yes, register anyway"): the standard's line that the new form
   waits for the proof needs that case (the standard session's file).

## 8. Where it stands

**The real push, 2026-11-29: failed, the two nodes made to pair, then passed**
(step 5 of the order below).

- James's Galaxy, attached to the M1: a debug build of main, 0.1.20 (22), over
  its 0.1.18 with `adb install -r`, identity and database kept (backup in
  `device-backups/galaxy-s23-retichat-0.1.18-2026-11-29`). Its first start
  ran the move (the old node told to forget its wakes, the token in the new
  form at the Google bridge, the relay registered at the new node), and the
  new node then woke it 13 times in 8 s, every wake received: the push path
  of the new protocol works.
- First check, 10:55 EST: no notification. A message from an app of the old
  version, sent once the Galaxy's app was closed, stayed at the old node:
  the two nodes did not pair for LXMF in production, so the old node's copy
  never reached the new node, and §5's "the two LXMF nodes peer" did not
  hold. Each node already held LXMF's most peers, 20, from the public
  network (the private rigs have no public nodes, so they paired there).
- The fix, on James's "Yes, apply it" after a test on the M5's private
  network: each node lists the other's `lxmf.propagation` address as a
  static LXMF peer (today's node `[peering] propagation_peers`, the new node
  `[propagation] static_peers`), both restarted 18:17-18:19 UTC. RFed
  aa86324 has the same lines in the two templates and in `deploy/NAS.md`.
  Stock LXMF 1.1.1 never syncs a static peer whose identity it could not
  recall when it activated it; the new node knew it, and its log after the
  start must not say `Could not recall identity`.
- Second check, 14:22 EST: notified ("Just received it"). The old app's
  message waited 4.4 minutes at the old node for its turn with the new node
  (the old node passes to its 21 peers one at a time, every few minutes
  each), then the new node woke the Galaxy in 18 s. So between an app of the
  old version and a moved app that is closed, a message notifies about 2
  minutes late on average and about 6 at worst; between moved apps, within
  seconds. Messages held at the old node before the pairing stay there
  (each store queues a message only for the peers it had when it came).
- The old node then made to push to the new node first (James: "Alter the
  old node to priority push to our new node"; RFed 0882fcc, deployed 19:57
  UTC, the old container kept as `rfed-old`): every 24 s round, a static peer
  lacking something has a sync session of its own, outside the outbound
  budget. Third check, 15:11 EST: from the old app's send to the
  notification on the Galaxy, about 7 s (the old node passed it on 3 s after
  it came, the new node woke the phone at once).
- Android released, 2026-11-29 20:24 UTC: James signed the APK and AAB;
  both carry the certificate of every release, 0.1.20 (22), and the
  classes.dex and native libraries of the unsigned build checked above
  (byte for byte); no database change since v0.1.19. Retichat-android
  dccc9fa `v0.1.20: release artifacts`, tag v0.1.20, pushed; the GitHub
  release v0.1.20 is the latest (APK dbd9a242…, AAB 69fbf315…).
- Left, James's: the Play upload; iOS 1.38 (39) archived and uploaded, and
  the push through TestFlight on an iPhone before review.

**Merged, pushed, the web deployed, the release builds checked, 2026-11-29**
(James, to "Merge and release in this order?": "Yes, go ahead"; the order is
the entry below).

- Step 1: LXMF-rust main 4e1b396..a2bbad3 and app-links main
  8dc3578..021a43a, fast-forwards, pushed.
- Step 2: Retichat-js main 970e19c..f550fce, pushed, and deployed with
  `./deploy.sh`: suite green with the boot gates (1523), the boot in headless
  Chromium, no strays on either node, then retichat.com and selectiv each 63
  of 63 files as f550fce (`verify-deploy.sh`). Before it, both nodes served
  9fe664a exactly (61 of 61): 970e19c, the channel order of 11-03, had never
  been deployed, so it went live with this deploy. Rollback: `./deploy.sh
  9fe664a`; each node also keeps `~/retichat-web-rollback`. The new node on
  the NAS: up since 11-28, no error in its log; no web device had linked to
  it in the first minutes (past midnight).
- Step 3: the bumps, Android `v0.1.20: version bump` bb45d19 (22) and iOS
  `Bump iOS app version to 1.38 (39)` e34ad43 (the four configurations);
  Retichat-android main 874c093..bb45d19 and Retichat-ios main
  1e30c05..e34ad43, fast-forwards, pushed.
- Step 4: the six main checkouts on the M1 on main at those tips (Reticulum-rust
  unchanged at d38cbbf); `PushBridgeAddress` added to the two untracked files
  beside today's keys (Apple e6f9e2ba…, Google 79f1bedc…; both apps read that
  key, iOS reads only it); one valid Apple signing identity.
- Release builds from the main checkouts, unsigned (James signs):
  - Android `:app:assembleRelease :app:bundleRelease`: 0.1.20 (22), minSdk 31,
    arm64-v8a and armeabi-v7a, 16 KB pages, the native library the one built
    from main's sibling Rust, `PushBridgeAddress` in its settings, the
    production node in its code and not the test node; natives and callbacks
    as for the branch's build above. classes.dex sha256 1d14e460…: a signed
    build of the same commit should carry the same.
  - iOS, an archive with signing off to a scratch folder: ARCHIVE SUCCEEDED,
    the app and its extension 1.38 (39), `PushBridgeConfig.plist` bundled with
    `PushBridgeAddress`, the production node in the binary.
  - The upgrade, on the M5, before James signs: v0.1.19 as published, then
    this 0.1.20 build over it, both re-signed with a throwaway key (deleted),
    on a throwaway emulator (deleted) with its network off before any
    install (ping exit 2). 0.1.19 started cold, identity 3216d4f6…, its chat
    list on screen; 0.1.20 installed over it started cold with the same
    identity and screen, its process up, no crash. Its first start ran the
    move: a new alias and wake address, the old node told once to forget the
    device (unanswered with no network, so not again, as answer 5 has it),
    home not linked for want of a network. The notification permission is
    granted before each start (`pm grant`), or the prompt left by 0.1.19
    takes the next start's intent and the new build never starts.
- Left, each James's: Android signed in Android Studio (APK and AAB into
  `app/release/`), then the checks, the release-artifacts commit, the tag and
  the GitHub release; iOS archived and uploaded in Xcode; before publishing,
  the real push (step 5 of the order: his Galaxy attached to the M1, then a
  debug build of main over its app; iOS through TestFlight).

**Ready to merge and release, 2026-11-29** (asked by the master session on
11-28, after James asked whether RFed was done: get the moved apps ready to
merge and release, and stop before any merge into main, push, release or web
deploy, each of which is his word).

- Main brought into the branches by merge commits; nothing rewritten (no
  branch is pushed). Android e2afe8e takes main's servers list (cf9cf33), the
  0.1.19 (21) bump (7a78d19) and its release artifacts (874c093). iOS 47e21c1
  takes the servers list (4413665) and the 1.37 (38) bump (1e30c05); the
  project file took both sides (the bump in the four configurations, and the
  extension's `RfedProtocol.swift`). Every file main changed is main's on the
  branch, and every file the branch changed is the branch's. app-links,
  LXMF-rust, Retichat-js and Reticulum-rust: main had nothing new. So each
  branch is now its repo's main plus its own commits, and each merge into
  main is a fast-forward.
- Checks run again:
  - Unit tests on the M1: Android 941 passed, none failed (934 before, plus
    main's 7 servers-list tests); iOS Swift 71 of 71 (the three FFI tests
    against a Mac Catalyst build of retichat-ffi from the branch); app-links
    124, retichat-ffi 96 (2 ignored), retichat-jni 59, LXMF-rust 216, all
    passed; the web's `npm test` 1497 passed, none failed (26 skipped: the
    boot gates, run on the M5 under `test:full` below).
  - Today's node and both push bridges (RFed main's rust/, 1b28629) built
    and tested against the branch's LXMF-rust and app-links: rfed 367,
    apns-bridge 44, fcm-bridge 39, all passed. Their image builds clone those
    repos' GitHub main, so their next build takes the branch in. RFed's
    Cargo.lock gains three lines for app-links (rmpv, serde_json, sha2, each
    already in it), which CI resolves itself (it builds without `--locked`).
  - An unsigned release APK of the branch, built on the M1
    (`:app:assembleRelease`), checked as 0.1.19 was: all 24 RetichatBridge
    natives added since 0.1.19 and every other one of ours have their `Java_`
    export in both ABIs' library (152 each; the natives without one are
    androidx camera and graphics and ML Kit's, in their own libraries); of
    the 24 callback methods the Rust side calls by name and descriptor, 23
    are implemented under them after R8, and the 24th (`onPacket`) belongs
    to `AppLinkPacketCallback`, which nothing registers (as in 0.1.19); 16 KB
    pages (`zipalign -c -P 16`, LOAD 0x4000); arm64-v8a and armeabi-v7a; the
    packaged library is the one built. Room stays at 19 (no entity, DAO or
    migration changed since 0.1.18).
  - On the M5: the branch synced to `s4w` as before, and the rig's test node
    (555b6730…) put back in place of the default (832d63a2…, production) in
    the three apps' copies (iOS `UserPreferences.swift`, Android
    `UserPreferences.kt`, the web's `app.js`; nothing else names it). Both
    builds checked by their strings: the test node in, the production node
    absent, the servers list in. The rigs' node (the M5's RFed-python,
    ea57fc1) is production's python/rfed (RFed 1b28629) in every module but
    `__main__.py` and `node.py`, which differ only by the start-up additions
    (status.json, `--logfile`, the guard against an empty Reticulum config).
    - Stages 1 and 2 (`tests/rfed_device/run.sh`): 86 of 86 (`rel-s12-001007`).
    - Stage 3: the carrier checks 13 of 13 (`rel-s3-001205`); the compile-only
      iPhone build succeeded.
    - Stage 4, iOS (`check4_ios.sh`): 14 of 14 (`stage8-s4-002027`). Its first
      run had 12 of 13 (`stage8-s4-001352`): the check started the stock LXMF
      peer again right after the offline send, and the peer's one SYNC reached
      A a second before the app's direct try gave up and its copy reached A
      (A's log: the peer's `/get` at 00:15:27, the app's `/propagation/upload`
      at 00:15:28). Both phone checks now bring the peer back only once the
      library logs "PROPAGATED held by propagation node" (6565d85; iOS gains
      that check, as Android has).
    - Stage 5, Android (`check5_android.sh`): 14 of 14 on the emulator and 14
      of 14 on the Pixel 5 (phone.sh before, point, back: its 108 data files
      and its settings as backed up, its package and radios as before).
    - Stage 6: 46 of 46 (`stage6-003016`; no request left for any host but
      127.0.0.1 and esm.sh); `npm run test:full` 1522 passed, none failed (one
      skipped, as before: it needs the repository's history).
    - Stage 7 (the backup the home node names; `stage7-003256`): web 25 of 25
      (`web_check7.mjs`), Android 16 of 16 (`android_named.sh`), iOS 17 of 17
      (`ios_named.sh`).
    - Left on the M5 for a re-run: `rel-s5.sh` (stage 5, the emulator then the
      Pixel 5) and `rel-s67.sh` (stages 6 and 7) in `~/Offline/apps-new-protocol`;
      the checks do not install the apps, so stage 4 is `simctl install` into
      4FD95E41 first, then `check4_ios.sh`. Nothing left running there.
- The order of the merges and of the web deploy (each step James's word):
  1. LXMF-rust and app-links: main fast-forwarded to the branch, pushed.
     Nothing runs from them by itself: the phones build them by path from the
     M1's checkouts, and RFed's images take them at their next build (checked
     above).
  2. The web: Retichat-js main fast-forwarded, pushed, then `./deploy.sh` in
     the M1's main checkout (retichat.com, then selectiv; it runs `test:full`
     with the boot gates and reads ../LXMF-rust's shared vectors, so it comes
     after step 1), then `verify-deploy.sh`. It goes before the phones
     because it is the one step that can be taken back at once
     (`./deploy.sh 9fe664a`, what both nodes served before: 970e19c was never
     deployed): the new node then carries real users before any
     phone update, which cannot be taken back once installed.
  3. The phones, together (iOS's `DefaultEndpointParityTests` reads
     ../Retichat-android): the bumps as each branch's last commit (proposed
     Android 0.1.20 (22), iOS 1.38 (39)), main fast-forwarded, both pushed.
  4. Before the release builds: the six main checkouts on the M1 on main at
     the new tips (`git branch --show-current` in each: the apps build the
     sibling Rust by path); `PushBridgeAddress` added to the two untracked
     files (values in STATUS.md, "BRIDGES SWAPPED 11-27"); for iOS,
     `security find-identity -v -p codesigning` first.
  5. A real push before publishing, which no rig has: on James's Galaxy
     (attached to the M1, running the M1's debug build), a debug build of the
     merged main installed over it (same key, data kept), a message with the
     app closed must notify; on iOS, the uploaded build through TestFlight on
     a phone before review (the notification extension runs only there).
  6. Release builds as for 0.1.19 and 1.37: James signs Android in Android
     Studio, and archives and uploads iOS; then the Android checks (cert,
     versions, the native library against jniLibs, the JNI names, 16 KB
     pages, Room still 19), the release-artifacts commit, the tag and the
     GitHub release; and on the M5, on a new emulator (not the rigs', whose
     app the checks use), the signed APK installed over v0.1.19 with data.
  7. The old node keeps running beside the new one until the three outside
     RFed nodes change over (§11), as James decided.
- Not checked, as before: the notification extension on a device and real
  APNs and FCM pushes (step 5 above); the side-by-side runs beside today's
  apps (not run again since stages 4 and 5); on a phone, the backup's
  settings screens and switching it off and on.

**The default node is the version-3 node on the NAS, 2026-11-27** (asked
by the master session; James, 11-27: "New version is the priority", then
"Yes, go ahead" to starting the node; iOS 47d4c48, Android cf3a86b,
web f550fce). The three apps' default node (iOS
`UserPreferences.defaultRfedNodeIdentityHash`, Android
`UserPreferences.DEFAULT_RFED_NODE_IDENTITY_HASH`, the web's
`DEFAULT_CONFIG.rfedNodeHash`) is `832d63a2f55608637f96c934497417fb`, the
node started beside today's on the NAS (container `rfed-python`), in place
of the private test network's `555b6730…`. Its rfed.link `e3d936c4…` and
lxmf.propagation `5eccac3c…`, as the master session gave them, are the ones
RNS derives from that identity (checked here); the apps derive them as
before, and nothing else in them names the default node. iOS's test of the
derived propagation expects `5eccac3c…` now. The push bridges' `rfed.push`
addresses are in no tracked file: the bridges were swapped the same day, and
their addresses go into the untracked release files at release time
("Before a release", in the stage 4 iOS entry below). iOS's example file of
those settings (`PushBridgeConfig.plist.example`, and the README) names
`PushBridgeAddress` now, the one key the branch's iOS code reads, in place of
today's two (iOS 73a7b21); Android's example already did. Android's code
still has readers of today's two keys that nothing calls
(`FcmBridgeHashes.registrationHex`, `relayHex`), left as they are. Unit tests on the M1: iOS
`RfedDerivedHashesTests` passed, the web's `npm test` 1497 passed, none
failed (26 skipped: the boot gates), Android 934 passed, none failed. Not run: any rig
or device check. The new node is production, and the rigs still give their
own node the test identity, so every check that relies on the default node
(each stage's "today's node judged of an old version: the default node",
and stage 7's home A) now names a node the rig does not run: run as they
are, those checks would point the apps at the production node. Before they
run again, the rig's own copy of each app needs the test node in place of
the default (the M5's build copies, and the web folder the rig serves).

**The web's lost close, fixed, 2026-11-25** (web 628c513, on James's word
after stage 8: "send the queue first"). `PostInterface.disconnect()` lets the
exchange in flight land, sends what is queued in a last exchange, and says
goodbye only after it, because an exchange that lands after a goodbye marks
the interface online again at the PHP node. Its `lastSend` settles once that
has ended, and `reconnect()` and the tab takeover wait for it: the next
session of the identity registers after it, since a newer registration
supersedes the token and the PHP node would refuse the last exchange. A
`check()` while it runs ends a hung exchange, as it does while running, and
the next carries the queue; a failure ends it, and what is left is said in
the log. An exchange answered after `disconnect()` counts only with a 200
and a JSON body (before, any answer passed). Five new tests, each failing on
the code before; `npm test` on the M1 1497 passed, none failed (26 skipped:
the boot gates); on the M5 stage 6 46 of 46 (`stage6-145057`) and stage
7's web check 25 of 25 (`stage7-145305`): B held no record of W half a
second after `/forget`, where it had held it about ten minutes; `npm run
test:full` 1522 passed, none failed (one skipped, as before: it needs the
repository's history). The phones' stage 7 checks were not run again (the
change is the web's alone). One cost: if the exchange in flight at a
reconnect or a takeover never answers and the page sees no network change,
the next registration waits until the browser fails that request; before,
it went at once and the close was lost.

**Stage 8, what goes is deleted, 2026-11-25** (Android 66f422e, a5ca0c7;
iOS 685e7fa, 042c141, 7ddf58e; web 27208a1, 0291f9d; app-links tests bb486b6,
798e202, df931f0, cf6f54b, 8e4d071, fa39d1e, 84cb59e, 56ab10e). §3's list, deleted from the
three clients; the overlap in LXMF-rust listed, nothing moved; every stage's
checks run again.

- Deleted, by client:
  - Android 66f422e: DistroFirst.kt, HeldLinkRegistrations.kt; the device's
    old inbox (`rfed.delivery`) and the wake relay hosted under its identity
    (`rfed.notify`), in RetichatBridge and retichat-jni; the channel stream and
    the old pull; DistroCodec's old readers; the old Distro payloads
    (`/rfed/distro/list`, register, announce); ConnectionStateManager's
    `rfedRouteIsSlow`, `rfedReachableNow`, `waitForRfedReachable`; the
    reconnects for the bridges' old addresses (the old removal goes as one
    packet). 1038 lines.
  - iOS 042c141: the same in Swift and retichat-ffi (`retichat_rfed_delivery_*`,
    `retichat_notify_relay_*`, the extension's old link request and decoder,
    `HeldLinkRegistrations`, `apns.register`/`apns.relay` with their plist
    keys, the old signed Distro payloads, the old post stamp).
  - Web 27208a1, 0291f9d: the Distro Sync proof of lib/distro_sync.js (only
    `sealForSync` is left), the old per-aspect addresses of
    lib/rns/rfed_channel.js, `ChannelStore.stampCost` with Channel Info's Stamp
    Cost row (it read a value nothing sets), the `aspects` parameter of the
    RFed link helpers; the two browser page tests brought to the standard's
    forms (`/channel/publish`'s `[channel, post, stamp]`, `/distro/sync`).
  - The Distro Sync proof as an upload's third element, in both phones
    (a5ca0c7, 7ddf58e), found in the last pass: without the RFed link
    the outbox still put the claim on an upload to the RFed node's own
    `lxmf.propagation`, and the new node's stock LXMF drops an envelope that is
    not two elements while the transfer is proved, so the entry would have been
    taken as delivered and lost. It could happen only before the node's
    announce was heard. Every upload without the RFed link is now LXMF's two
    elements; with it, a sealed entry is `/distro/sync` as before. Kept: the
    signature the seal makes, stored with an owed entry (a column of the
    outbox's table on both phones) and read by nothing now; dropping it is a
    schema change, left for when the store changes anyway.
- The overlap in LXMF-rust (the branch's a2bbad3), for moving out; nothing moved:
  - `distro.rs`, all of it RFed's: the Distro message and its receipt; the
    custom types and `DISTRO_MARKERS`; `delivery_hash`; the seal
    (`seal_for_sync`, `sync_transient_id`, `Sealed`); `propagation_payload`
    and `sealed_upload` (with the claim `None` now); `unwrap_blob`; the group
    sync (`GroupSync`, `set_group_sync_fields`, `read_group_sync`); the old
    Distro Sync proof (`sync_signed_bytes`, `SyncClaim`, `decode_sync_extension`,
    `verify_sync_claim`), which today's node (RFed-rust) still reads.
    - The phones' bindings call `delivery_hash`, `seal_for_sync`,
      `sync_transient_id`, `distro_announce_app_data`, `propagation_payload`,
      `sealed_upload`, `unwrap_blob`, `set_group_sync_fields`, and
      `sync_signed_bytes` only where a message received direct is signed for
      the stored column above.
    - No caller outside LXMF-rust: `register_payload`, `list_payload`,
      `announce_payload` (the old Distro payloads), `read_group_sync`.
  - `lxmf.rs`: `SF_RFED_DISTRO`, `distro_from_app_data`, `peer_is_distro`
    (a Distro's announce flag); `lxm_router.rs` routes a message to a Distro
    address PROPAGATED on that flag (line 2176).
  - `name_ledger.rs`: no name on a message to one's own devices, recognised by
    `DISTRO_MARKERS`.
  - `channel.rs`: the channel post inside RFed's channel envelope, used by
    both bindings.
  - `handlers.rs` `app_link_reconnect_handler`, `ffi.rs`
    `router_register_app_link_reconnect_handler`, `cffi.rs`'s binding and the
    inbound request callback of a held link: comments still name today's
    addresses (`rfed.delivery`, `rfed.channel.subscribe`,
    `rfed.notify.register`, "the soft-cut transition").
  - Not overlap: the router's propagation carrier (`PropagationCarrier`,
    `set_propagation_carrier`, `upload_via_carrier`), LXMF's own terms with
    nothing of RFed in it (answer 3); `msgpack_keys.rs` is parity.
- Left outside the apps, not touched: test-harnesses/distro-pipeline's
  `stage3.mjs` and `probe_channel.mjs` read `rfedDeliveryDest`, which the web no
  longer has.
- Every stage's checks again, on the M5 with RFed-python 6eaf429 (its rfed/
  md5s as the build session's copy):
  - Stages 1 and 2 (`tests/rfed_device/run.sh`): 86 of 86.
  - Stage 3: the carrier checks 13 of 13 (run `stage8-s3-092728`); compile-only
    builds for an iOS device and for Android, again after the proof went;
    unit tests on the M1: app-links 124, retichat-ffi 96, retichat-jni 59 (60 before the
    proof's test went), Android 934 (935 before the gate's test went), iOS
    Swift 68 of 71 (the 3 that need the simulator framework, as before) and
    the outbox's files again after the proof went (DistroOutboxTests 81,
    DistroOutboxWiringTests 21, DistroSyncMigrationTests 2, DistroOfflineTests
    13, DistroChannelsFFITests 17).
  - Stage 4, iOS (`tests/stage8/check4_ios.sh`, new: stage 4's checks as one
    script, the app's sends made on its screens with the UI driver): 13 of
    13. Today's node judged of an old version and the default taken; chats
    both ways with the stock peer, one through A's propagation while the
    peer was away; a wake through the Apple bridge into the file and the chat
    taken at the next start; a channel joined and posted on the app's
    screens, the device's post pushed to it; the device's Distro taken on the
    Identity screen, and the app's next join as Distro Sync to the device.
  - Stage 5, Android (`tests/stage8/check5_android.sh`): 14 of 14 on the
    emulator, and 14 of 14 on the Pixel 5 (phone.sh before, point, back: its
    data folder and settings as backed up, its radios as they were).
  - Stage 6: 46 of 46; the web's `npm run test:full` 1518 of 1519, none failed
    (one skipped: it needs the repository's history).
  - Stage 7, with the deletions and the proof's removal built: Android 16 of
    16, iOS 17 of 17 (runs `stage7-110410`, `stage7-112150`), web 24 of 25.
    The web's one failure: after `/forget` at B (backup switched off) B kept
    W's empty silent record, because the page's close of that link never left
    it. Settings' save reconnects right after the give-up, and the page's
    disconnect stops its exchange interface with the close still queued
    (`lib/rns/interfaces/post_interface.js` `disconnect()` lets an exchange
    in flight land and sends nothing queued). B dropped the link at its own
    timeout, about ten minutes later. Today's web loses queued closes at every
    reconnect the same way. Fixed after stage 8 by having the interface send
    what is queued before it stops (web 628c513, the entry above). The phones close the link
    after `/forget` at once (iOS `ops.close`, Android `RfedLink.drop`); not
    run on a device.
- Found by the re-runs and fixed (tests only):
  - stage 7's rig started the web's gateway after A and B had announced, so
    the gateway learned their link addresses only by path requests; stock RNS
    1.5.2 batches in-flight path requests in every instance, transport or
    not, and answers them with itself as next hop (Transport.py 1862-1880,
    2430-2455). Every link request to A through the gateway was lost until A
    announced again; this was the first run's "not explained" of the morning.
    `s7.sh web-start` now starts A and B again after the gateway (8e4d071).
  - The web check left A stopped when it ended early, so the Android check
    after it found no home; it starts A again now (8e4d071).
  - The iOS app kept the backup an earlier run named (its preferences), so it
    did not ask; the check clears it first, as the Android check does
    (8e4d071).
  - Restarting A and B at one moment, A missed B's announce and named no
    backup (A knows B only by it): A starts first now, and B once A is up
    (fa39d1e).
  - The iOS check's step for the notification extension (798e202) had B wake
    the device while its registration there was silent, and a silent
    registration wakes for nothing (RFed.md §7.1). The wake is made while B is
    active now, and its push is handed to the simulator only after the app
    made B silent again, as APNs may hand a push over late: the extension's
    active hello at the backup the wake names makes the registration active
    behind the app, the extension records that, and the app takes the record
    at its start and makes B silent again (fa39d1e).
  - The two new scripts' own faults, found on their first runs: the LXMF
    peer was started from the wrong folder; the app logs, which keep every
    run, were cut by time alone, so a line of the day before passed; the
    scripted device's channel post is plain text, which Retichat does not
    read, so the push to the app is what is checked; and on iOS a node named
    on the app's command line (ios.sh start) overrides what the app saves, so
    the default node it took for today's never became home there: the check
    sets today's node in the app's preferences and starts it with no node
    named. The notification extension does not run for a push handed to the
    simulator by `simctl push` (its log: the notification added and shown,
    no service extension), so stage 7's iOS check writes the extension's
    record itself and checks the app's side of it (56ab10e; the record,
    84cb59e).
- Not checked:
  - The notification extension's own run on a device: its pull, its active
    hello at the backup a wake names, its writing of the record, its budget
    and scheduling; APNs and FCM themselves (pushes go to files; on Android
    the wake is handed to the app by its debug receiver).
  - The side-by-side runs beside today's apps (stage 4's iOS 1.36 (37), stage
    5's beside today's Android): not run again.
  - On a phone: the backup switched off (`/forget`, then the link closed; on
    the web the close reaches B since 628c513, above), the Settings screens for the backup, switching
    automatic off and on, a home change asking the new home, `no_backup` from
    a named node (unit tests cover them); the old-node notice on screen (its
    log line only); the slow-route paths and the own wake address with a mesh
    radio.
  - iOS Swift tests that need the simulator framework (3).
  - retichat-ffi's `delivery_transient_id_tests` failed twice in one run on
    the M1 before any change and passed when run again: not looked into.

**The home node names the backup node, 2026-11-25 morning** (app-links
92bbc53, ce3feb0, 2866139, 51f22b6, f5a18b6; Android 0eb7985, 36c44aa, eecf788,
55f2dad; iOS 0b9bdd6, 86eb652; web 8380812). James's answer to "Should the phones hear RFed nodes' announces,
so they can pick a backup themselves?" was: "Have the phone query the RFed node
for a backup node. It gets set on the phone automatically. User gets a setting
that enables automatic backup node". A brief went to the standard's keeper
(the notes folder, `backup-from-home-brief-2026-11-25.md`); the standard took
it as item 25 (RFed-spec-next a3cd1c0: `/backup` in §3.3, §7.2's last
paragraph, §7.3), for every device, and briefed the build session for the
node. Built as §7 now says, in all three clients.
- Checked: app-links 124 tests (the request and its answer; `backup_named`
  with the announce held, another address of the same identity, nothing
  held); Android's 935 unit tests; iOS's backup tests (the core against a
  fake: home asked at the first hello after a start and not again, the node
  taken at once or from its path response, one of another version, one that
  takes no backups, home itself, none named and asked again at the next
  start, a refusal, backup or automatic off, the user's choice, no_backup,
  a home change dropping the node named and asking the new home); the web's
  1496 tests (its 38 backup tests: the request's form, the node named taken
  at once or from its announce, the refusals, Settings); the JNI and FFI
  crates type-check.
- On the M5, 2026-11-25 07:12 to 08:10, with RFed-python 6eaf429 (the node
  answering `/backup`; its rfed/ md5s checked before and after) and stage 7's
  two-node rig (`tests/stage7`: `web_check7.mjs`, `android_named.sh`,
  `ios_named.sh`): A named B to every client, each took it, brought it in
  step, served from it while A was down, and went back.
  - Web 24/24 (the second run). The first run's page never linked A: its
    first link request entered the gateway and never reached A, in the rig's
    first seconds; explained at stage 8 (the gateway, started after A had
    announced, held a path through an instance that forwards nothing). A browser device opened after A restarted
    linked at once, asked `/backup` and was named B.
  - Android 15/16, after a fault the run found and 55f2dad fixed: take()
    checked the link awaited with AtomicReference.compareAndSet, which
    compares by identity, so the node named was never taken (the unit tests,
    on the source, could not see it). Also the check marked its time by the
    M5's clock while the emulator's ran about 10 s behind (2866139).
  - iOS 10/11.
  - The one failure on each phone is the check's, not the app's: the app
    still running went back the moment A returned (Android 07:58:20, iOS
    08:05:02, "silent again" in their logs, B's store silent), before the
    check's next start, after which it looked. The checks now see either
    (51f22b6, f5a18b6); not run again.
- Not checked: the phones' Settings screens (the switch, the node named
  shown), switching automatic off and on, a home change asking the new home,
  and `no_backup` from a named node, on a device (the unit tests cover them).

**Stage 7, backup, 2026-11-25 early** (app-links a889426, the design in §7
above; Retichat-js 574aabd; Retichat-android a96bf57, 74ae138, 4dad802,
ca1c19b; Retichat-ios 6529109; app-links tests/stage7). Checked on the M5
with two new nodes, home A and a backup B that lists A as its peer, with home
stopped and started again.

- app-links a889426: `on_node_heard`, each node's link announce with its
  version, its backup flag and its hops, for the automatic choice.
- Built in each client as §7 says: the choice, keeping the backup in step
  with a silent hello, the switch over with `since`, the backup serving while
  activated (posts, Distro Sync, registrations, LXMF), the way back, wakes
  naming the backup, giving up a node (a hello, a pull, `/forget`), and the
  settings (a Backup node switch, a Backup RFed node field, a line while the
  backup serves). Three agents built them, one a client; I reviewed each and
  ran its tests (web 1495 and the boot gates 50 of 50; Android 935; iOS 72
  of 72 and a typecheck against the iOS SDK).
- Found on the M5 and fixed:
  - the way back raced an active hello at the backup: at a start the app
    linked the backup with an active hello while it linked home, the
    backup took both hellos in one second, and its store kept the device
    active while the app recorded it silent. Now a start, and a wake not
    naming the backup, link home first; the way back closes the backup's
    link, says the silent hello on a fresh one, and records it only once
    accepted (Android 74ae138; iOS had the same, fixed in 6529109);
  - LXMF held at the backup was fetched before the carrier was set there,
    and never again: the fetch is owed and goes when the carrier is set
    (Android 74ae138; iOS the same);
  - a wake naming the backup waited behind the start's attempt at home and
    ended at its 25 s budget without collecting: it collects at the backup
    first (Android 4dad802);
  - home's announce was dropped with every other (drop_announces), so with
    home back the app stayed on the backup until its next start or wake:
    home's and the backup's link addresses go on Transport's watchlist
    (Android ca1c19b; iOS had it);
  - iOS said hello again at an old home after its `/forget`; it now moves
    the channels to the new home first, as Android and the web do.
- Checks, all passing on the last run of each:
  - the web (`web_check7.mjs`, 22 steps): B chosen automatically (its
    announce reached the page through the PHP node), brought in step
    silently; home stopped, a post and a chat at B kept and not sent; a new
    start: over to B (`since` 47 s), B active in its store, the post and the
    chat from B; W's post through B reached the other browser device; home
    started: back on home's announce, B silent in its store; a post at B
    reached W through home; backup switched off: a hello, a pull and
    `/forget` at B, nothing of W left registered there;
  - Android on the emulator (`android_check7.sh`, 14 steps): the same, with
    the backup given in its settings; a wake through B's relay and the FCM
    bridge's file collected at B within 3 s;
  - iOS on the simulator (`ios_check7.sh`, 10 steps): the same up to the
    wake, with the backup given as a launch argument and what arrived read
    from the app's store.
- For James: a phone hears no announce it did not ask for
  (drop_announces), so it can never choose a backup by itself; the checks
  gave the phones B. Letting the link announces of RFed nodes through takes
  a change in Reticulum-rust's drop of announces (it passes watched
  addresses only); otherwise phones use only the user's choice.
- For the standard (the standard session's file): RFed-python's `/forget`
  ends the channels, Distros and relays and keeps the device's own row (its
  hello and active flag) until it expires, where §7.1 says that afterwards
  the node "knows nothing of the device".
- The web departs from the plan's order in one place: a page that starts
  with the backup activated uses the backup at once and links home again
  beside it (on home's announce, a page resume or the exchange's return),
  rather than waiting out a failed attempt at home first; home is still
  tried at each start, since its path request brings its announce.
- Not built: `/forget` at both nodes when the identity is removed, on the
  phones, which have no way to remove their identity. Open: the iOS
  notification extension says its own active hello at a backup a wake
  names, which the app's record does not know of until its next wake there.
- Not checked: the automatic choice on the phones (above); the wake on iOS
  (it goes through the notification extension: no device); the phones'
  settings screens (the backup was given by preference or launch argument);
  giving up a node on the phones (checked on the web).

**Stage 6, the web, 2026-11-24 night** (Retichat-js ea18f27, 19660f4; app-links
tests/stage6). Checked in headless Chromium on the M5 against the new node,
through a private PHP node and its gateway rnsd, everything on 127.0.0.1;
nothing deployed.

- Retichat-js ea18f27, the move:
  - lib/rfed.js (new, MIT): a device's forms, ported shape for shape from
    src/rfed.rs, with its tests' vectors in rfed.test.mjs. None of it is in
    lib/rns, the browser's Reticulum stack, which carries Mark Qvist's
    notice. lib/rns/link.js changes by one option passed on: a request sent
    as a Resource tells its first advertisement, as sendResource does, so
    the "never left" ruling (2026-10-10) holds for a large Distro Sync.
  - app.js: only a node that announces version 3 on rfed.link is used; a
    chosen node of an old version gives way to the default node, and the
    user is told under the status dot in the apps' words until they dismiss
    it. rfed.link identifies, then says hello, and is used only once the
    hello is accepted; a refused hello closes it; a hello a day old is said
    again before the next request. The run after each hello goes in James's
    order, one at a time, the newest parked. The two pushes are answered
    `[true]`, `[false,"failed"]` or `[false,"invalid"]`. Channels: subscribed
    with wake false; a post stamped at the announce's cost or the hello's VIP
    cost; pulls by pages, at most 8 at a hello, as the phones. Distro Sync
    goes by `/distro/sync`, proved by its `[true]`, stamped at the RFed node's
    LXMF cost less its flexibility. `/forget` goes when Settings change the
    node (before the change) and when the identity is deleted. An LXMF
    upload is stamped at the announce's cost less its flexibility (§8), 8 at
    the new node; the web stamped at the full 16, 256 times the work in a
    browser. DEFAULT_CONFIG's node is the test network's 555b6730 until
    release, as for the apps.
  - Gone: the per-aspect destinations, the rfed.delivery inbox, the stream
    opens, `_bindRfedLinkForDistroPush`, the `/delivery` and `/notify` pushes,
    the signed payloads, the old answers and pages, the stamp cost from the
    subscribe answer, and the Distro Sync proof inside an upload. The web had
    no caller of `/distro/list` or `/notify/clear`.
- Retichat-js 19660f4, found by the browser check: the page did not boot
  ("Buffer is not defined"). lib/rfed.js hashed the push paths at load, and
  in a browser the hash needs the global Buffer, which app.js sets only once
  its imports have run. npm test runs under Node, which always has a Buffer,
  so it cannot see this. The boot gates (RETICHAT_BOOT_TESTS=1, which
  deploy.sh always runs) can.
- Tests: 29 files moved to the new forms, and rfed.test.mjs added (22 tests
  on rfed.rs's vectors). npm test: 1457 pass, 0 fail, the 26 boot-gate tests
  skipped as before. The boot gates were also run once on the M1: 50 of 50.
  A sub-agent moved the client and its tests; I read its report and the
  diff, and ran both suites again myself.
- Checks on the M5 (tests/stage6: `s6.sh`, `web_check.mjs`), 46 of 46 on a
  fresh rig (run stage6-215217). Two browser devices, A and B, with the
  scripted device and the stock LXMF peer:
  - A pointed at today's node: found it of version 2, used the default, its
    hello accepted there. B did the same from Settings, after its `/forget`
    at the new node. A did it again in the real page, with the notice on
    screen (screenshot in the session notes).
  - LXMF stamped at 8, from the live announce.
  - A channel: subscribed; posts both ways between A and B as
    `/channel/delivery`; A's post was pushed to the scripted device too.
  - Chats with the stock LXMF client: direct both ways, and a propagated one
    pushed live as `/lxmf/delivery`.
  - A Distro held by A and B: registered and announced. A join and a leave
    each went as Distro Sync, proved by `[true]` and pushed to the other,
    which applied it.
  - A closed: 30 posts and a chat waited at the node. At A's next start the
    hello listed them; A pulled the posts in 2 pages and the chat by LXMF's
    `/get`.
  - `/forget` when Settings changed the node and when the identity was
    deleted. After B's, its next hello registered its channel and Distro
    again and handed in the Distro's announce.
  - Nothing of today's protocol reached the node, and there was no page
    error. The pages reached only 127.0.0.1, and esm.sh for the importmap's
    pinned libraries, as deploy.sh's boot gate does.
  - The first runs failed on faults of the check itself, now fixed: the
    scripted device posts plain text, which Retichat does not read; a
    channel name had no root; a post raced B's subscription.
- For stage 8, left by the move: lib/distro_sync.js's proof, claim and
  sealed upload (only `sealForSync` is used), with the entries' `syncSig`
  still made and not read; lib/distro_outbox.js `syncProofKept`;
  `ChannelStore.stampCost` and `setStampCost`; in lib/rns/rfed_channel.js
  `rfedDeliveryDestHash`, `rfedChannel*DestHash` and `channelDeliveryHash`;
  the `aspects` parameter of `_ensureRfedLink` and `_getRfedDest`;
  `_uploadOwed`'s send on a newer link (rfed.link is never replaced while
  open); and two test-harnesses scripts that read `rfedDeliveryDest`
  (distro-pipeline/stage3.mjs, probe_channel.mjs).
- Not checked in the browser:
  - a post stamped at a cost (the rig's node asks none);
  - "Load earlier messages" on screen (its unit tests are moved);
  - a Distro Sync large enough to go as a Resource;
  - a direct message that falls back to propagation (the stamp target was
    checked at 8);
  - a deployed PHP host's headers (the boot gates check the .htaccess
    policy).
- For the standard (the standard session's file): §5.5 gives a device no
  rule for a Distro Sync refused `too_large`, a refusal that will not change.
  The apps and the web keep it owed and send it again each time the link
  comes up. The Pixel showed the same for `not_registered`: owed sent-copies
  for a Distro the device no longer holds (stage 5 above).
- Today's node and the web: the web never registered a wake there, so
  answer 5 has nothing to send. Its channel subscriptions and Distro
  registration at today's node expire.

**Stage 5, Android, 2026-11-24 evening** (Android 18caf3b, a0bf814, 69e05e9, ab56300;
app-links 4b21a25; iOS 6123651, 47251f1, d249998). Checked on the M5's
emulator, then on the Pixel 5 (below).

- Android 18caf3b: the same move as iOS, in Kotlin: RfedLink with the hello,
  the two pushes and the switch from an old-version node (a toast, then the
  service starts again on the default); RfedHello (new) in James's order;
  channels, Distro, Distro Sync, the alias and its wake address, the bridge
  token on `rfed.push`, the FCM wake opened with the alias (WakeWorker), the
  carrier set on the event of LXMF's announce; RfedProtocol (new) over
  retichat-jni's `nativeRfed*`. The stream opens, the start's per-channel
  requests and re-registrations are gone.
- app-links 4b21a25: an old removal whose path does not come is told as not
  proved, so the app's one re-send at the next start follows (answer 4).
- iOS 6123651 and Android: the old removal goes at two starts at most, once
  in each, and never at any other time (answer 4, "Yes, at next start").
  After stage 5, on James's "Yes, register anyway": not proved at the second
  start either, the token goes in the new form all the same, and the relay
  through the bridge with it (iOS 44016ef, Android d672f35). Checked on the
  M5 in a fresh rig (run stage5b-*), both apps: the removal sent at two
  starts with no bridge on the network and not proved; at the second the
  log says the token goes in the new form all the same; with the bridges
  back the bridge holds the token and the relay through it is registered.
  A propagated message while the Android app was stopped woke it through
  its bridge (a push in the file); the iOS app fetched its message when it
  next started. In that fresh rig the iOS app heard nothing from the hub at
  its first three starts (its path requests went unanswered, though a stock
  client had the same path from the hub in 0.6 s); its fourth start, five
  minutes on, linked at once. Not explained; below the app.
- Both apps, on a low data rate connection (§6.5): the first link of a start
  to the home node is judged by the round trip Reticulum measured as it came
  up (over 1 s slow), and a slow one hosts the wake address as a mesh radio
  does. This was in the plan (§6 above) and missing from stage 4.
- Checks on the M5's emulator (Android 16, radios off, the app reaching the
  hub on 127.0.0.1 by `adb reverse`), the stage-4 rig with the FCM bridge as
  well (`rig.sh` starts it when its folder is there):
  - pointed at today's node: told it once, found it of version 2, switched to
    the default node with the toast on screen, started again there;
  - the hello accepted, the carrier set at 8; the old FCM removal proved, the
    token registered in the new form, the relay through the bridge;
  - chats both ways (pushed live, direct, propagated and fetched by stock
    LXMF); a wake through the FCM bridge into the file, opened with the alias
    by the worker (the debug receiver hands it the push's `wake`), and the
    message fetched;
  - a channel joined, posted, pushed to the scripted device, its echo taken;
  - a Distro imported, registered, announced, pulled; a channel join as
    Distro Sync, proved and pushed;
  - beside today's node and today's iOS app: posts both ways, a chat from
    today's app through both nodes' LXMF and an FCM wake, Distro messages both
    ways.
- The stage-4 leftovers, on both apps:
  - a removal not proved: a stand-in holding the test bridge's identity
    (`tests/stage4/no_proof_bridge.py`) received each removal and proved
    none. Each app sent it at its first start and once more at the second,
    and at the third sent nothing and registered no token; the stand-in
    received exactly two from each, none after the second start, none when
    it announced again;
  - the switch notice on screen in the simulator and in the emulator (two
    screenshots in the session notes);
  - a slow route: a proxy on 127.0.0.1 holding each chunk 0.7 s each way
    (`tests/stage4/slow_route.py`) gave each app a round trip of 1.41 s to
    the node. Each judged its connection low data rate at its first link,
    hosted its wake address, registered its relay with no bridge, and closed
    its link when idle. For a propagated message from the stock LXMF client
    the node woke each app straight at its wake address (proved at the first
    try, the proof after 1.41 s); the app opened its link, said hello (LXMF
    listed), fetched the message and closed the link again;
  - the bridges back after the stand-ins: the first start's removal went
    unproved (the hub's ingress control was still holding the restarted
    bridge's announces, so the removal had no path past the hub), and the
    one re-send at the next start was proved and the token registered in
    the new form, on both apps;
  - the tests: Android's unit tests on the new forms (19 files; 913 pass,
    one of them new, below); iOS's source tests on the new forms (17 files;
    70 of 70 pass). The three FFI tests link a Mac Catalyst build of
    retichat-ffi made offline into a scratch folder, since Frameworks/ is
    not in git; their missing MeshWake.swift dated from before the move, as
    did a check in DistroChannelsFFITests that failed one run in 256 (now
    fixed). Two sub-agents moved them; I read their reports and diffs and
    ran both sets again myself.
- Found by the moved tests and fixed (Android 69e05e9): a hello's run that
  threw left its node marked as running, so every later hello there was
  parked and each wake's collection waited until WakeWorker gave up. The
  error is now said and the node freed; a test pins it. iOS's run cannot
  throw.
- For stage 8, left with no caller by the move:
  - Android: DistroFirst.kt; HeldLinkRegistrations.kt;
    `PropagationStream.openAccepted`; DistroCodec's `isAffirmative`,
    `decodePullResponse`, `notAYes`, `describeAnswer`; in RfedChannelClient
    `publishRefusal`, `liveStreamFilterIds`, `channelStreamBind`,
    `channelsOnNode`, `channelsForWakePull`, `ALREADY_RESUBSCRIBED`,
    `pullDeferredForNode`, `pullPushChannels`; RetichatBridge's
    `notifyRelayStart/Stop` and `MeshWakeCallback`, `rfedDelivery*`;
    `WakeWorker.runPropagationOnce`; ConnectionStateManager's
    `rfedRouteIsSlow`, `rfedReachableNow`, `waitForRfedReachable`, and its
    reconnects still set for `fcm.register` and `apns.*`.
  - iOS: RfedChannelClient's `decodePullResponse`, `msgpackSigned`,
    `pullPushChannels`; NSEDistroPull's `linkRequest` and
    `NSEDistroPullDecoder`; RetichatBridge's `meshWakeStart/Stop` and
    trampoline, with `retichat_notify_relay_*` in retichat-ffi and its
    header; `DistroFirst.thenResubscribe`; `RfedDistroClient.pullForStart`;
    DistroCodec's `notAYes`, `describeAnswer`, `pullErrorCode`;
    HeldLinkRegistrations and `RfedLinkHeldOps`; ConnectionStateManager's
    `rfedRouteIsSlow`, `rfedReachableNow`, `waitForRfedReachable`. Stale
    comments: RfedChannelClient.swift 2049, 1332, 1733; ChatRepository.swift
    685; RetichatApp.swift 230, 401, 434.
  - Tests that still exercise some of these say so in their headers.
- Left as they were, on both apps: the screens' 2-3 s refresh of the node's
  status pill (it reads whether a path to the node is known, not the link),
  the 5-minute LXMF poll in the foreground, and the 0.5 s path poll at
  start.
- Found, not from the move: Android's cached-app freezer. When the frozen
  process thaws (a broadcast, the activity coming forward), the blocked TCP
  read returns EINTR and Reticulum-rust's TCP read loop takes the interface
  offline; it reconnects about 5 s later. Today's app has the same code.
- The Pixel 5, 2026-11-24 night (app-links tests/stage5: `p5.sh` for the
  rig, `phone_update.sh`; RFed-python tests/apps `phone.sh` and
  `android.sh`):
  - Its store was version 19 already. Its 0.1.17 was built from 4195938,
    which has DirectUploadMigration, and its database read version 19. So
    the phone test was never blocked: the "store 18" said here before was
    wrong. On James's "Yes, update it" the phone went to 0.1.18 all the
    same: the M5's debug build of 3596f08, the release commit, which differs
    from 4195938 by the version numbers alone and is signed with the same
    debug key. It went on as `phone.sh` would do it: a backup first, the
    radios off and no network shown before the install, no process started,
    every data file unchanged (108), the radios put back, the app left
    stopped.
  - `phone.sh` then put the branch's build on it, with its own data and its
    radios off, reaching the rig alone over USB (run stage5p-222627):
    - the hello accepted at once, on a fast connection;
    - LXMF stamped at 8;
    - its 8 channels, joined at its old node of version 1, moved to the new
      node and subscribed there;
    - the old FCM removal sent at start 1 and proved by the bridge, the
      token held in the new form, and the relay through the bridge;
    - chats both ways with the stock LXMF client, direct;
    - a channel joined and posted: its own echo, and the post pushed to the
      scripted device;
    - a Distro made on the scripted device, imported, registered and
      announced, and a join on the phone as Distro Sync, proved and pushed
      to the device;
    - with the app stopped, a propagated message woke it through its one
      relay. The bridge proved the wake at the first try and wrote it to its
      file; that push's wake, handed to the worker, brought the hello (LXMF
      listed) and the message within 2.5 s.
  - `phone.sh back` then put 0.1.18 and every data file back (108, all as
    in the backup), with the radios as they were.
  - Not repeated on the phone: the side-by-side part with today's node and
    today's app (done on the emulator).
  - Found on the phone: its own data held two owed sent-copies (§17.11) for
    a Distro it no longer holds. At the link's coming-up they went as
    Distro Sync, and the node refused both `not_registered`. They stay owed,
    so they go again, and are refused again, at every coming-up. The log
    line misreports the refusal as "its packet was reported lost (the
    receipt timed out)". Not fixed: it is the same gap as `too_large` in
    the standard's §5.5 (stage 6 below). An owed Distro Sync needs a rule
    for a refusal that will not change.
  - An artifact of the check: `phone.sh point` sets the node before the
    first start, so "the old node told once to forget this device's wakes"
    was the new node. In a real upgrade it is the node the user had.
- Not checked: the notification extension (no real device); a real FCM or
  APNs push (the bridges write to a file).

**Stage 4, iOS, 2026-11-24 evening** (LXMF-rust a2bbad3; app-links 6c24d55;
iOS 96fdd69, 6f0ebd3, bb13fc0). Checked on the M5; the source tests under
Retichat-ios/tests are not moved yet.

- The router's stamp cost: the carrier gives it (LXMF-rust a2bbad3, its own
  commit with two tests; 186 pass). With no carrier the router does what it
  did. Nothing of RFed in it.
- app-links 6c24d55: `rfed_app::on_propagation_heard` (each lxmf.propagation
  announce heard with LXMF's terms, the event the app sets the carrier on);
  `AppLinks::requests_in_turn_identified` and `rfed_app::hello_then` (the hello
  then requests on one link, for the notification extension); the old token
  removal asks for its path when none is known and sends when it arrives. 121
  tests pass.
- iOS 6f0ebd3: RfedLink with the hello, the two pushes and the switch from an
  old-version node; RfedHello (new), which brings the node and the device in
  step after each hello, the Distro first, and replaces the start's
  per-channel requests and the stream opens; channels, Distro, Distro Sync,
  wakes, the bridge token, the extension on the new forms; the default node in
  one constant (the test node until the NAS node exists); `appLinkSend` waits
  for ACTIVE on the link's status events instead of the 100 ms poll. It builds
  for the simulator, app and extension.
- Checks on the M5, in a simulator, against the new node (RFed-python), with
  `tests/stage4/rig.sh` (one stock transport hub on 127.0.0.1 joining the new
  node, today's node, the push bridge writing pushes to a file), a stock LXMF
  client (`tests/stage4/lxmf_peer.py`) and the scripted device of stages 1 and
  2:
  - pointed at today's node, the app found it of version 2 when its hello
    went unanswered, switched to the default node, said so, and started again
    there (answer 2); it had told today's node once to forget its wakes,
    answered true (answer 5);
  - the hello at the new node accepted, and its answer brought in step: the
    relay registered, channels and the Distro found as they should be, the
    Distro queue and LXMF fetched when listed;
  - the carrier set at 8 on the event of LXMF's announce; the app's propagated
    message held by the node, and fetched from it by the stock LXMF client;
  - the token removed in the old form, proved by the bridge, then registered
    in the new form and the relay through the bridge registered (answer 4);
  - chats both ways (pushed live, direct, propagated through the node);
  - a wake through the bridge into the file while the app slept, and at the
    app's start the hello listed the message and the app fetched it;
  - a channel: subscribed, the app's post pushed to the scripted device, its
    echo taken once;
  - a Distro shared with the scripted device: imported, registered,
    announced, pulled; the app's channel join went as Distro Sync, proved, and
    was pushed to the scripted device; the device's Distro Sync pushed to the
    app (refused `failed`: the device's text is no LXMF message);
  - beside today's node and today's app (iOS 1.36 (37) in a second
    simulator): posts crossed both ways; a chat from today's app to the moved
    app while it slept went through both nodes' LXMF (stamp 8 taken) and woke
    the moved app through the bridge; the moved app's Distro Sync reached
    today's app, which joined the channel as "joined on another device".
- Found and fixed on the way: the old removal never went when only the
  bridge's rfed.push was known (the removal address's path is asked for now);
  the token waited for "next start" when the bridge was not heard yet (it
  waits for the bridge's path and key now, an event); a relay registered twice
  at one start (once now).
- Not checked: the notification extension (a push handed to the simulator by
  `simctl push` does not run it here); the notice of the switch on screen
  (only its log line); a removal not proved and sent at the next start; the
  slow-route paths and the own wake address with a mesh radio (no radio in a
  simulator); the source tests under tests/, which still pin the old forms.
- Before a release: the default node constant (`555b6730...`, the private
  network's node) becomes the NAS node's (done 2026-11-27, the first entry
  of this section); the release PushBridgeConfig.plist needs
  `PushBridgeAddress`, the bridge's rfed.push.
  - Since the bridges were swapped (2026-11-27, James: "Yes, swap them"):
    at release time, add `PushBridgeAddress` to
    `Retichat-ios/Retichat/PushBridgeConfig.plist` and
    `Retichat-android/app/src/main/assets/PushBridgeConfig.json` in the M1's
    main checkouts, beside today's keys. Not before: the releases build from
    those checkouts, which stay untouched until then, and the files are
    untracked, so they stay where they are through the merge.
  - The values go in no tracked file: these two files are kept out of git
    for a reason. They are in STATUS.md under "BRIDGES SWAPPED 11-27", and
    the master session hands them over at release.

**Stage 1, built and checked 2026-11-24** (app-links b59a55b, 15680d2).

- `src/rfed.rs`: the forms above; 15 unit tests. The whole crate's 106 tests
  pass; against it LXMF-rust's 189 pass, and retichat-ffi and retichat-jni
  compile (their lock files take the two new dependencies: iOS 44f5e52,
  Android 45494bc).
- The held link's opening (`LinkOpening`, `AppLinks::set_link_opening`,
  `AppLinks::repeat_opening`). Found while building: `AppLinks::status`
  reported a held link ACTIVE from the link's own state, so an app waiting
  for ACTIVE could have sent a request while the hello was still on its way,
  and been refused `no_hello`. Now a link whose opening is not yet accepted is
  reported ESTABLISHING and its handle is not handed out.
- On the M5, `tests/rfed_device/run.sh` with RFed-python d8b9ee8 and today's
  node (the build of 11-23 that production runs), all on 127.0.0.1: 42 of 42
  checks passed (run `stage1-124225`): the version check against today's node,
  the hello and its lists, the cost from the announce and a VIP's own,
  subscribing, posts with and without a stamp, live pushes to both devices
  and the poster, a refused push queued and pulled, what waited while a
  device held no link, unsubscribing, a Distro's registration and pull, a
  relay, `/forget`, and every answer within 5 s.
- Not yet: no app calls any of it (stage 4 on); the Distro announce, Distro
  Sync, wakes and LXMF are stage 2.

**Stage 2, built and checked 2026-11-24** (app-links b90a808, de12fbd),
without LXMF propagation, which waits for question 3.

- `src/rfed.rs`: the alias's wake address; a wake read, and one opened with
  the alias as a bridge's push carries it, with the push's id; the wake
  address hosted, proving every packet that reaches it; `/register` and
  `/unregister` at a bridge on a link identified with the alias
  (`AppLinks::request_once_identified`, new); today's removal of a push
  token (§11); the Distro's announce, made and signed with the Distro's key
  as Reticulum makes one; the registration's signature; the Distro Sync
  message and its stamp, at LXMF's terms read from the node's
  `lxmf.propagation` announce. 22 unit tests; the crate's 113 pass.
- Found while running: Reticulum-rust hands a request handler a msgpack
  `bin` as its bytes themselves, and any other value as its msgpack
  encoding, so `/lxmf/delivery` is read as the message as it is. And a
  bridge's key may reach a device only after a while on a fresh network
  (Reticulum holds back the announces a new connection brings): an app that
  does not know its bridge's key asks for the path, and registers when the
  answer comes (stage 4).
- On the M5 with RFed-python d8b9ee8, today's node and the Apple bridge of
  `push-new-form` (51adf14, pushes written to a file): 74 of 74 checks,
  stages 1 and 2 together (run `stage2-131536`): the wake address hosted and
  announced; a post's wake straight to the device, proved, then link, hello
  and pull; the token at the bridge; a wake through the bridge, its push's
  id and collapse id, opened with the alias, then link, hello and pull; no
  push once the token is removed; today's form of the token removed (the old
  address proved nothing, as question 4 says); the Distro's announce handed
  in, sent on unchanged into the network, held by the node, with and without
  a ratchet; a Distro Sync pushed to the other device and opened with the
  Distro's key, not handed back to its sender, and one that waited, woke no
  one and was pulled.
- Not yet: a message for a Distro from outside, which comes by LXMF
  propagation (with question 3); the Google bridge; the Distro Sync wake at 64
  waiting; a wake address on a radio or a slow connection; no app calls any
  of it.

**The router's hook in LXMF-rust, 2026-11-24** (LXMF-rust c589873, on its
own, on the master session's go-ahead).

- The router's propagation carrier speaks LXMF's own terms only: an upload
  handed the message's `propagation_packed` and ended held, refused with
  LXMF's error code, or not proved; a get handed LXMF's `/get` data and
  answered as `/get` answers. With a carrier the router reads LXMF's cost from
  the `lxmf.propagation` announce, as with none; with no carrier it does what
  it did. Set with `LxmfClient::set_propagation_carrier`.
- Removed from the port: the RFed carrier with its paths, its `bin`-wrapped
  upload and today's answers; the reading of today's node announce and the
  choice of carrier by it; the token bookkeeping; the C functions
  `lxmf_client_sync_rfed_carrier`, `lxmf_propagation_carrier_complete` and
  `lxmf_rfed_node_protocol_version`. Their RFed side is app-links'
  (`rfed::carry_upload`, `rfed::carry_get`, `UploadOutcome::in_lxmf_terms`,
  `rfed::NodeAnnounce`).
- LXMF-rust's 185 tests pass (the carrier's rewritten for the new hook; the
  four of what left went with it).
- **The branch's apps do not build until stages 3 and 4**: the iOS app's
  Swift (`LxmfClient.swift`, `RfedLink.swift`, `CRetichatFFI.h`, a test) and
  the Android binding (`retichat-jni`) still call the removed functions.
  Main and the M1's main checkouts are untouched.
- Still RFed in LXMF-rust, outside the hook, for stage 8: the Distro code
  (`distro.rs`), the `rfed.distro.*` custom types the name ledger knows, and
  comments naming today's RFed addresses in `ffi.rs` and `lxm_router.rs`.

**Stage 3, the phones' bindings, 2026-11-24** (app-links 7fe445a; iOS
adf6044, 634d937; Android 764c840). Stopped here for a question to James
(below); stage 4 not started.

- app-links `src/rfed_app.rs`: the standard in plain values (hex, JSON) for
  both bindings: requests made from JSON by path, answers and pushes read, the
  differences after a hello, the hello on the held link, the post stamp, the
  alias and its wakes, the bridge, today's token removal, the Distro's
  registration and announce, Distro Sync. 5 tests; the crate's 121 pass.
- retichat-ffi `src/rfed.rs` (`retichat_rfed_*`) and retichat-jni
  `src/rfed.rs` (`nativeRfed*`): the same calls over it, and `rfed_carrier`,
  the router's propagation on the held link in the terms of LXMF-rust's hook.
  The Android binding's three calls over what LXMF-rust removed are gone, so
  it builds again. Both crates' own tests pass.
- On the M5 (`tests/carrier/carrier_checks.py`, run `stage3-144904`, a release
  build): 13 of 13. Two LXMF clients as the app runs one, each with the RFed
  carrier on its held link to the new node: an upload by the router made SENT
  by the node's `[true]`; the waiting message collected by the router's get
  and taken in; a second pushed live and taken in.
- Found: the router stamps an upload at the cost the node's
  `lxmf.propagation` announce gives, as stock LXMF does, and the new node
  keeps LXMF's own 16 (taking 8 for today's apps). On the M5, one core, a
  release build, the two uploads took 2.7 s and 69 s with their stamps; a debug
  build had not finished one in seven minutes. Today's phones stamp at the 8
  today's node asks, which takes a moment. Distro Sync is stamped at the cost
  less the flexibility (§5.5), so 8.
- **Question for James.** Today a phone stamps each LXMF message it uploads
  at its node's LXMF cost, 8, which takes a moment. The new node keeps LXMF's
  cost of 16 and takes 8, and a moved phone, like any LXMF app, stamps at the
  full 16: on the M5 an upload took from 3 s to over a minute, and a phone is
  slower. Should the moved phones stamp at what the node takes (its cost less
  its flexibility, 8: a change to our LXMF port's router, which stamps as
  LXMF does), should the new node announce a lower LXMF cost (LXMF goes no
  lower than 13), or are the slower sends accepted?

**Stage 2, the phones' LXMF on the one link (answer 3), 2026-11-24**
(app-links 90c26be, 3b3e205, 3cc50b0, 98e3faa).

- `src/rfed.rs`: the RFed carrier. `carry_upload` sends LXMF's packed upload
  as it is on `/propagation/upload` and reads `[true]` or `[false, reason]`
  (`UploadOutcome`); `carry_get` sends each request of LXMF's get on
  `/propagation/get` and hands back LXMF's answer. Each is decided by its own
  events; on a fast route the wait to the first sign of its answer, and
  between a Resource's progress, is watched against 5 seconds. 24 unit tests;
  the crate's 115 pass.
- On the M5 (run `stage2-133352`), 86 of 86 checks with stages 1 and 2:
  besides the above, an LXMF message uploaded on the link and pushed live to
  the device it is for, named by its transient id; one collected with LXMF's
  two-phase get on the link, the one already pushed reported had, and the
  node then holding none; a message for the Distro uploaded through LXMF,
  taken by the node and pushed to both devices; one that woke a device holding
  no link, which then pulled it; and the bridge's proof of the old removal,
  which `push-new-form` gives since 0c5bf8e (answer 4).
- Seen: a device that closes its link right after a push, before its
  `[true]` reaches the node, is woken for the same item and gets it again
  (§3.4: an item can come twice; the app knows it by its hash).
- The router's hook in LXMF-rust: done on the go-ahead (above).
