# HSYNC Client — p2p (P2P) mode

Server-less mode: peers discover each other — via mDNS on the LAN (default) or
through a `rdv/1` rendezvous across networks — **elect a master**,
and the master serves files over HTTPS/WSS while slaves sync to it. The master
is a **transport coordinator**, not an authority: every node applies the same
causal vector-clock arbitration (ADR-0022). Security and election rules are
SSOT in `hsync-common`.

> **Domain-critical**: before changing rendezvous/election/security, read
> [`hsync-common/docs/p2p-protocol.md`](https://github.com/albertsdk/hsync-common/blob/main/docs/p2p-protocol.md).

## Entry & roles (`p2p_handler.py`)

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `run_p2p_mode` | `hsync_client/p2p_handler.py::run_p2p_mode` | start rendezvous, elect, branch to role; kicks off the background SNTP clock-offset probe (`timesync.start_ntp_clock_offset_probe`) so rendezvous never waits on an external time source |
| `_run_as_master` | `hsync_client/p2p_handler.py::_run_as_master` | start the `P2PServer` (HTTPS REST + WSS on **one** port, with `P2PWebSocketServer` attached as the canonical `/api/v1/buckets/{bucket}/events/{cid}` route) + watcher; **readiness threshold**: after the listener is bound, the watcher is running and `update_server_ready()` ran, it logs `[READY] Master ready — serving …`. It re-checks `peer_manager.is_master()` first and yields instead of advertising readiness when a peer won during the startup window (a loser that advertised `server_ready` would out-rank the winner and re-serve the same bucket — see [decisions.md](../decisions.md)). On `WatcherStartError` (the watcher could not start even on the polling fallback, see [modules/sync-core.md](sync-core.md) "Watcher lifecycle") it does NOT advertise `server_ready` and backs off `WATCHER_START_RETRY_DELAY_S` before the rendezvous loop retries |
| `_run_as_slave` | `hsync_client/p2p_handler.py::_run_as_slave` | TOFU-pin master, select the reachable data-plane endpoint (`_select_master_endpoint`: a multi-candidate rendezvous peer is probed host/LAN-first in **parallel rounds** — `_probe_round`, a short `MASTER_PROBE_FAST_TIMEOUT_S` round first and the full `MASTER_CANDIDATE_PROBE_TIMEOUT_S` only for the candidates that stayed silent — with the candidate order deciding the *preference*, so a LAN path wins in milliseconds while a silent candidate costs one round instead of one timeout each; a single-candidate peer keeps its endpoint), refresh tuning, then connect + sync; on `WatcherStartError` it backs off `WATCHER_START_RETRY_DELAY_S` before re-entering the rendezvous loop (a kernel limit never clears at the normal cadence) |
| `_evaluate_master_pin` | `hsync_client/p2p_master_connect.py::_evaluate_master_pin` | apply pin decision before slave connect |
| `_refresh_p2p_network_tuning` | `hsync_client/p2p_serving.py::_refresh_p2p_network_tuning` | re-derive autotune-managed keys from real master RTT (slave, post-rendezvous) |
| `NO_MASTER_WARNING_TIMEOUT` | `hsync_client/p2p_handler.py::NO_MASTER_WARNING_TIMEOUT` | warn when no master appears |

The outer rendezvous loop also owns the **one-shot window**: with `ONE_SHOT` and
a finite `RENDEZVOUS_TIMEOUT` it arms `rendezvous_deadline` (`hsync_client/p2p_handler.py::run_p2p_mode`)
and, once that deadline has passed with no live peer, logs `No master elected -
this client is alone, nothing to sync` and returns `ExitCode.P2P_NO_PEER` (5)
(`hsync_client/p2p_handler.py::run_p2p_mode`). The gate exists because a lone eligible node is already
MASTER at rendezvous start (see the election section below), so without it the
continuous master role would turn `--once` into a run that never ends. A master
that has live peers — and any continuous run, which has no deadline — keeps the
continuous role; `RENDEZVOUS_TIMEOUT=0` explicitly waits forever
(`docs/scheduling.md` is the user-facing SSOT for the code table).

## Rendezvous & election (`p2p_peers.py`, `p2p_rendezvous*.py`)

The former single `p2p_peers.py`/`p2p_rendezvous_mdns.py` is split by responsibility so peer state can be fed
by **two** rendezvous sources (mDNS and rendezvous), with the sync core unaware of
which is active. With no rendezvous the mDNS plan runs alone; with a rendezvous
configured `HybridRendezvous` runs **both** over one shared `PeerManager`:

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `RendezvousPlan` | `hsync_client/p2p_rendezvous.py::RendezvousPlan` | minimal interface every plan implements (`start`/`stop`/`wait_for_rendezvous`, `update_endpoint_ready`/`update_server_ready`/`update_server_not_ready`, `set_connected_clients*`, `port`, `peer_manager`) |
| `RendezvousPlanState` | `hsync_client/p2p_rendezvous.py::RendezvousPlanState` | shared trivial state and the single `create_peer_manager()` builder (`port`, `peer_manager`, `set_connected_clients_provider`), plus `_init_common_fields()` — the election-advertisement fields both plans set identically |
| `PeerManager` | `hsync_client/p2p_peers.py::PeerManager` | tracks peers, runs election, liveness (shared) |
| `Peer` | `hsync_client/p2p_peer_models.py::Peer` | a discovered peer (cid, endpoint, cert_fp, sync_direction); a **slotted** dataclass (one instance per peer, so no per-instance `__dict__`) |
| `PeerSnapshot` | `hsync_client/p2p_peer_models.py::PeerSnapshot` | immutable projection for the handler |
| `get_free_port` / `HSYNC_P2P_LISTEN_PORT` | `hsync_client/p2p_peers.py::get_free_port` / `hsync_client/p2p_peers.py::HSYNC_P2P_LISTEN_PORT` | bind an ephemeral serving port |
| `MdnsRendezvous` | `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous` | mDNS/Zeroconf plan (browse + advertise); always active. Advertises A and AAAA records for the active interfaces whose families the data-plane listener bound (`get_local_addresses`; IPv4 until `update_server_ready`/`update_endpoint_ready` report the dual-stack bind), so a multi-homed node is discoverable on any of its networks and an IPv6-only LAN works through ULA/global addresses |
| `HybridRendezvous` | `hsync_client/p2p_rendezvous_hybrid.py::HybridRendezvous` | runs mDNS + rendezvous over one shared `PeerManager` when a rendezvous is configured; with `CONFIG["MDNS_ENABLED"]` off, `build_rendezvous_plan` returns the rendezvous-only plan instead (exclude the local network: `--no-mdns` / `HSYNC_MDNS`) |
| `HsyncServiceListener` | `hsync_client/p2p_mdns_listener.py::HsyncServiceListener` | Zeroconf callbacks (add/update/remove; parses the ``connected`` TXT value). Promotes a discovered peer's same-subnet address to its primary one (`dial_candidates`) and, when the peer advertises several interfaces, keeps them all in `Peer.endpoints` so the dial probe picks the reachable one |
| `NetworkChangeMonitor` | `hsync_client/net_watch.py::NetworkChangeMonitor` | host address/link changes shared by both plans: the mDNS rebuild and the rendezvous endpoint republish (see [net-watch.md](net-watch.md)) |
| `_NetworkCloseWaker` | `hsync_client/p2p_websocket.py::_NetworkCloseWaker` | closes the slave WSS the moment `NetworkChangeMonitor` reports a change, so `_run_as_slave` re-enters the rendezvous loop and reconnects on the fresh interface instead of blackholing on the old one until the keepalive ping times out |
| `_ws_liveness_timeouts` | `hsync_client/p2p_websocket.py::_ws_liveness_timeouts` | `open_timeout`/`ping_interval`/`ping_timeout` for the slave WSS, derived from the autotune network class (`CONFIG["P2P_NET_CLASS"]`, set by `p2p_handler._refresh_p2p_network_tuning`): a high-RTT mobile path gets a longer, more tolerant set |
| `_MasterEndpointGuard` | `hsync_client/p2p_master_connect.py::_MasterEndpointGuard` | reports that the master's advertised endpoint changed mid-session (address, port, or candidate list; also when it disappears). `_run_as_slave` passes it to `p2p_websocket_client` (`endpoint_guard`), which closes the WSS (`hsync_client/p2p_websocket.py::_close_ws_on_endpoint_change`) so the loop re-selects the master endpoint — directly, or through the relay — instead of dialing the stale address for the whole session |
| `HSYNC_SERVICE_TYPE` | `hsync_client/p2p_rendezvous_mdns.py::HSYNC_SERVICE_TYPE` | `_hsync._tcp.local.` mDNS type |
| `TunnelSession` / `LoopbackTunnel` / `bridge_stream_to_local` | `hsync_client/p2p_tunnel.py` | the **transport-agnostic tunnel core** every data-plane transport implements: `TunnelSession` is the only contract (`open_stream` → one paired duplex stream, `close`), `LoopbackTunnel` binds `127.0.0.1` once and multiplexes every accepted TCP connection onto that single stream with `encode_substream`/`read_substream` (kind, stream id, payload length) plus the in-band keepalive, and `bridge_stream_to_local` is the serving-side mirror (lazy local dial on the first DATA byte, CLOSE back when the local listener refuses, a closed stream id never re-opened). The rendezvous relay implements the session in `hsync_client/rdv_relay_transport.py` and adds only its framing (`relay_connect`/`relay_attach`), refusal codes and trust checks (`hsync_client/rdv_relay.py`) |
| `DirectServer` / `DirectDialer` / `DirectAcceptor` | `hsync_client/p2p_direct.py` | the **direct data plane**: QUIC on the peers' own punched UDP socket, ALPN `hsync_client/constants.py::DIRECT_ALPN`, presenting the device certificate (`hsync_client/ssl_utils.py::load_or_create_master_cert`) and verifying the peer's pin **after the handshake and before any application byte** (`_verify_pin` → `DirectPinMismatch`). `DirectServer` answers STUN on that socket (shared `hsync_common.stun` codec) and bursts state-free punch probes (`punch`); `DirectDialer.connect` is the `idle → probing → connected | failed` machine (one handshake attempt on the published local port, window `P2P_QUIC_PUNCH_WINDOW_S`, budget `P2P_QUIC_HANDSHAKE_TIMEOUT_S` — aioquic's own Initial retransmissions are the spray); `DirectAcceptor` runs the listener's thread/loop and **adopts the process data socket** (`P2pUdpSocket.take_socket`), bridging every accepted stream to the local HTTPS/WSS port with `bridge_stream_to_local`. `DirectTunnel` is the slave-side façade the handler drives: it binds the loopback endpoint once, punches/attaches underneath it and re-punches on loss (same contract as the relay dialer), and reports the socket back with `P2pUdpSocket.released` when it closes it |

Election is delegated to the common SSOT: `PeerManager._elect_master` builds
`ElectionCandidate`s and calls `hsync_common.protocol.p2p.elect_master`
(`election_sort_key`: `server_ready`, then the highest `epoch` (leadership term),
then `prefer_master`, then `inbound`, then bidirectional `sync_direction`, then
lowest `cid`; `--prefer-master`/`--never-master` honored). No component reads a
clock: two hosts share no timebase they can trust without an external reference,
so a start-time rule would hand mastership to whichever clock runs fastest
(ADR-0054). `PeerManager.set_local_server_ready(True)` opens a term one above
every term seen, and the record it advertises carries it, so a partition heal
keeps the newest mandate (ADR-0055). Each rendezvous plan calls
`PeerManager.elect()` once at start, so a node with no peers yet still resolves
its role (a lone `--prefer-master` node serves immediately, which is what lets a
joining slave connect) — the election otherwise runs only on peer add/remove, a
local readiness change and the stale sweep. The election log names the sort-key
component that actually decided it (`hsync_client/p2p_peers.py::PeerManager._election_reason`:
the first key on which the winner beat the runner-up, or its own strongest
preferred flag when it ran alone) — two peers that both advertise `server_ready`
are separated by `cid`, so restating `server_ready` there would misdirect
diagnosis. A host with no SNTP answer takes a second-resolution reference from the
rendezvous `ack` echo (`hsync_client/timesync.py::record_rendezvous_clock_offset`,
ADR-0055), which is TLS-pinned and traverses the same path as the lease.
TXT records advertise `protocol`, `cert_fp`, `sync_direction`,
`peer_download` and the election flags.

**`inbound`** is the election input that keeps a relay-only node from winning.
The rendezvous plan sets it once UPnP confirms an external port
(`hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._set_inbound`), mirrors it into the shared
`PeerManager` (`set_local_inbound`) and advertises it on `register`; mDNS peers
parse it from TXT and `PeerManager.add_peer` OR-merges it across sources, since
an mDNS record never knows it. A node that can be dialled directly serves every
peer without the relay, so it out-ranks a relay-only one. The TXT
`peer_download` flag means the node serves blocks (its absence says nothing
about its inventory: that is a WSS capability, below). Whether a node's HTTPS
seeder is reachable *now* is not a rendezvous fact either: it is carried by the
authenticated WSS session and its capacity advertisement (ADR-0030).

**No early incumbency claim (E2).** A node must not advertise `server_ready`
before it has had one chance to see an already-serving peer, or it out-ranks that
peer and splits the bucket until the next election. `hsync_client/p2p_handler.py::run_p2p_mode`
therefore holds the claim while `_master_claim_settled(plan)` is false: a
rendezvous-aware plan reports `discovery_settled()` only after its first answered
`query` (or a bounded grace, `MASTER_CLAIM_SETTLE_S`, so an unreachable node
never blocks a lone master from serving); mDNS-only plans are always settled.

The rendezvous plan also supplies the **data plane** when no candidate is dialable
(`hsync_client/rdv_relay.py::RelayDialer` / `RelayAcceptor`, ADR-0047): the master registers a
relay listener with the node as part of the serving role
(`hsync_client/p2p_master_connect.py::_start_master_relay`, withdrawn by `_stop_p2p_serving`), and a
slave that failed every direct candidate asks the node for a tunnel. The serving
role also owns the **direct** tier on that path: `_start_master_direct` binds the
punched QUIC listener on the published data socket and `_punch_known_peers`
bursts at every known peer's udp candidate once per window, so an
address-restricted NAT on the master side admits the dialer's first `Initial`
(the punch is bidirectional; a burst from one side alone only works through
full-cone NATs).
(`hsync_client/p2p_master_connect.py::_relay_master_endpoint`) and dials the loopback endpoint it gets
back. The bytes are the peers' own TLS, so certificate pinning still authenticates
the master and the displayed master address stays the real one. Each TCP
connection a sync cycle opens against the loopback endpoint (REST requests plus
the WSS channel) is **multiplexed onto the tunnel's single relay session** with a
small framing layer (`hsync_client/p2p_tunnel.py::encode_substream`: kind, stream id, payload
length, payload) that the node never inspects — it stays an opaque byte pump — so
one tunnel costs one `relay_connect`, not one per connection. The relay dials
over the client's selected rendezvous transport (`hsync_client/rdv_relay_transport.py::_relay_session`:
QUIC = one connection with many streams; TLS/TCP = one connection per relay
stream, pinned to a single resolved IP so every attach reaches the node instance
holding its `relay_id`). The session
survives the gaps between data traffic through two pings on
`hsync_client/constants.py::RELAY_KEEPALIVE_INTERVAL`: one on a dedicated control stream (a
third of the node's QUIC idle, so a single lost ping — or its ACK, on lossy
CGNAT/mobile UDP — cannot idle-terminate the tunnel) and one on the data stream,
which also keeps the node's per-session idle pump from reaping it. The full chain
is exercised end-to-end by `tests/test_bb_p2p_rendezvous_relay.py` (gated
`HSYNC_BB_P2P=1`, sibling rendezvous with `--relay`): the test-only seam
`hsync_client/p2p_rendezvous_rdv.py::_TEST_ADVERTISED_ENDPOINTS_ENV` makes the real master
publish only undialable candidates on a single host, so the slave's probes fail
and the file exchange must ride the relay — no real NAT isolation needed.

The seam accepts a ``[proto:]host:port`` form (``proto`` = ``tcp`` default or
``udp``), which is how `tests/test_bb_p2p_direct.py` forces the direct tier: the
node runs **without** ``--relay``, the master advertises only its udp data socket
(``udp:`` entry, port taken from the ``[P2P QUIC] publishing udp candidate`` line),
and the slave must punch, attach and sync through the tunnel with no ``[RELAY]``
line at all. Its second case pins the kill-switch (``HSYNC_P2P_QUIC=0``: no udp
candidate, no probe, TCP only).

When the node **refuses** to pair — `relay_unavailable`, the usual case for a node
started without `--relay` — the refusal code reaches the handler
(`hsync_client/rdv_relay.py::RelayDialer.refusal`, aggregated by
`hsync_client/rdv_relay.py::FailoverRelayDialer.refusal`) and
`hsync_client/p2p_master_connect.py::_warn_relay_unavailable` logs and publishes one actionable
warning per master (`source="relay"`, `reason="relay_unavailable"`, message names
`--relay`) instead of leaving only the generic `No reachable endpoint for master`
line; it fires only after every direct candidate failed and is deduped per master
so the rendezvous loop's retries do not repeat it. The structured counterpart goes
through `hsync_client/events.py::emit_warning`, which the desktop surfaces as a banner.

The middle tier has the same blind spot from the other side: a punched path that
never opens looks exactly like a peer that published no udp candidate, so the user
cannot tell that the two networks refuse punching (symmetric NAT, a UDP-blocking
firewall) and that every session now pays the relay hop.
`hsync_client/p2p_master_connect.py::_warn_direct_unavailable` publishes one
warning per master (`source="p2p_quic"`, `reason="direct_unavailable"`, message
names `--relay` and `--no-p2p-quic`) and
`hsync_client/p2p_master_connect.py::_clear_direct_warning` retracts it as soon as
a direct session pairs; `--no-p2p-quic` never raises it, because a tier the
operator disabled is not a degraded path.

A failed endpoint selection never re-enters the loop unthrottled: the branch pulls
a fresh rendezvous sample (`RendezvousPlan.request_sample`, so a master that
restarted on a new ephemeral port is learned at once) and pauses
`hsync_client/p2p_handler.py::_endpoint_retry_delay` (`RECONNECT_DELAY`, clamped
to `[1, 30]`) before returning to the rendezvous loop. Without both halves the
loop ran one iteration per ~10 ms against the dead endpoint, saturating the log
and starving the retry that would have used the new address; the recovery is
covered by `tests/test_bb_p2p_rendezvous_rdv.py::TestMovedMasterEndpoint`.

Serving side, the master's relay listener survives the node dropping it. A
relayed slave is seen by the master as `127.0.0.1` (the acceptor demultiplexes the
relayed stream onto the local data plane over loopback, opening a local
connection only on the first `DATA` frame for a stream id, so a connection that
never sends bytes never reaches the master's TLS listener), so a dropped control stream surfaces as a normal
`WebSocket client disconnected: 127.0.0.1` and the master's status falls to
`waiting`. `hsync_client/rdv_relay.py::RelayAcceptor._run` ends as soon as its control stream
dies (`_read_incoming`/`_keepalive` returning, not only `stop()`), clearing
`_registered` so `active` reports no listener once the node dropped it;
**An outage never republishes a loopback endpoint.** `get_local_ip` falls back to
loopback when the host has no route (`OFFLINE_SOURCE_IP` in
`hsync_client/net_watch.py`), so
`hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._republish_stale_endpoint`
treats that sample as "no usable address" and publishes nothing: otherwise the
node advertised a candidate no peer could dial and discarded the previously valid
endpoint for the whole outage. The network monitor wakes the lease loop once the
address is real again, which does republish.

`hsync_client/p2p_handler.py::_run_as_master` calls `_start_master_relay` on **every** re-entry,
so the next one-second tick re-offers a listener the node dropped.

The local node's candidacy can also be dropped at runtime
(`hsync_client/p2p_peers.py::PeerManager.set_master_candidacy`): a client parked in
continuous dry-run, waiting for the desktop's `PREVIEW`/`SYNC` commands, cannot
serve, so it is excluded from the election — a peer that elected it would wait
forever for its `server_ready`. `hsync_client/p2p_handler.py::_run_as_slave` calls
`hsync_client/p2p_rendezvous.py::RendezvousPlanState.set_master_eligibility(False)` around the
`_run_stdin_wait` call and restores it when the dry run ends. The withdrawal
must reach the **wire**, not only the local election: the plan re-announces
`never_master` and no `prefer_master`
(`MdnsRendezvous.refresh_election_advertisement` re-registers the TXT,
`RdvRendezvous` bumps its advert generation, `HybridRendezvous` delegates to
both), because peers only rank the advertisement they receive.

**The dry-run phase ends for good once a plan is applied.** After `SYNC` the
slave is a live engine: it runs the initial sync, opens its WebSocket and starts
its watcher. `hsync_client/preview.py::_run_stdin_wait` returns whether it applied
a plan, and `hsync_client/p2p_handler.py::_run_as_slave` mirrors the flag onto its
own `config` (`config["DRYRUN"] = False`): `set_config` copies the values, so the
`DRYRUN=False` written on the global `CONFIG` by the SYNC handler was invisible to
the copy this function re-reads on every rendezvous iteration. Without it a link
drop sent the reconnected run back into the preview branch, where it parked
without reopening the WebSocket or the watcher — the desktop stayed "waiting"
until a manual restart. When the command channel ends **without** applying a plan
(stdin closed, or not a pipe/terminal) the process stops instead: the live event
path is not gated on `DRYRUN`, so falling through would let a "preview only" run
write files. Server mode takes the same decision in
`hsync_client/main_logic.py::_run_remote_mode`.

The automatic dry-run preview first probes the master's data endpoint
(`hsync_client/p2p_serving.py::_master_endpoint_reachable`, a short TCP connect). A master
that just exited can still look "fresh" to `reconcile_stale_peers`, and
previewing against its dead endpoint would burn the whole retry budget and
surface a spurious error. When the probe fails, the slave demotes that peer
(`PeerManager.remove_peer`) and returns to the rendezvous loop, so the election
picks a reachable node.

### Network-change recovery

Rendezvous recovers on its own when the host loses and regains connectivity
(`hsync_client/net_watch.py::get_network_monitor`, one shared polling thread — see
[net-watch.md](net-watch.md)). Both plans subscribe in `start` and unsubscribe in
`stop`; the callback runs on the monitor thread.

- **mDNS.** The advertised addresses are re-sampled on a return transition:
  `MdnsRendezvous._on_network_change` calls
  `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous._rebuild_mdns`, which retires the
  previous `Zeroconf`, creates a fresh instance, re-registers the record on the
  current addresses and recreates the `ServiceBrowser`. The record carries A/AAAA
  records for the bound-family interfaces (`_local_ips`, sampled by
  `get_local_addresses`; the recovered source address heads the list) so a peer on
  any of the node's
  networks discovers it. A rebuild (not an in-place
  `update_service`) is what restores the per-interface sockets and multicast
  memberships an interface bounce destroys **and** replaces the advertised A
  records, so peers stop dialing the pre-outage addresses. A failed heartbeat
  re-announce triggers `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous._recover_mdns`,
  which first reconciles the sockets (`Zeroconf.update_interfaces`) and escalates
  to a rebuild when that fails.
- **rendezvous.** `refresh` carries no endpoints, so a lease that survives the
  outage would keep relaying the old candidates. The monitor callback only wakes
  the lease loop; before each action the loop runs
  `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._republish_stale_endpoint`, which
  compares the sampled address with `_published_local_ip` (recorded by the last
  endpoint register) and the *local* candidate list with
  `_published_endpoints_sig` (a new/removed interface, or the test file seam) and,
  on a difference, clears `_published_endpoints`, drops the UPnP
  mapping/`_external_port` from the previous network (address change only) and
  forces a full register with the fresh candidates. The observed
  (server-reflexive) candidate is excluded from the signature: it is re-learned
  on every register and must not look like a change.
  `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._advertised_signature` builds it. The
  test-only seams (`_TEST_ADVERTISED_ENDPOINTS_ENV`, and the re-read-on-every-call
  `_TEST_ADVERTISED_ENDPOINTS_FILE_ENV`) feed the same list, so
  `tests/test_bb_p2p_master_endpoint_change.py` can move a *running* master.
- **Self-record.** `hsync_client/p2p_peers.py::PeerManager.set_local_addresses` follows the new
  addresses (all announced interfaces), so the node's own record seen looped back
  is not reported as a duplicated device identity by
  `PeerManager._is_foreign_duplicate` whichever interface the record lists first.

Protocol-mismatched peers are ignored.

**Serving role: command channel and sync status.**
`hsync_client/p2p_handler.py::_run_as_master` runs outside any asyncio loop (it yields with a
plain sleep), so the slave-side readers in `preview.py` never see its commands: a
front-end's `PREVIEW`/`SYNC` would be silently dropped and its file table would
stay on the pre-connect state while the status bar already said "connected".
`hsync_client/p2p_master_channel.py::_MasterChannel` therefore runs
`hsync_client/stdin_commands.py::StdinCommandHandler.run_in_thread` (a plain thread on a
duplicate of stdin, same line contract as the async reader) for the whole master
stint and answers `PREVIEW`/`SYNC` through
`hsync_client/master_status.py::MasterSyncStatus`. That thread waits on stdin **and** on a wake
pipe (`select`): closing a descriptor does not interrupt a pending `os.read`, so
`hsync_client/stdin_commands.py::StdinCommandHandler.stop_thread` writes a byte to the wake
pipe — closing it instead made `_MasterChannel.stop` burn its whole 5 s
`thread.join(timeout=…)`, the same budget the desktop allows between `SIGTERM`
and `SIGKILL`. On Windows `select` cannot wait on a pipe, so `run_in_thread`
takes `hsync_client/stdin_commands.py::StdinCommandHandler._run_blocking_thread`
instead: it blocks on the read and ends at EOF, with no wake pipe (the caller
ends the read by closing the process). The master is the source of the share, so
`get_files_remote()` (the configured server URL) says nothing: the classification
compares the local listing with the identities the devices published, read in
**one** pass by `hsync_client/p2p_inventory.py::P2PInventoryStore.compare_share` (the union,
the per-identity holder count and the per-device tallies), never by
`holders_for` (a JOIN per file). A local file a device holds is `synced`, one
nobody holds is `to_upload`, a path only the devices hold is `to_download`, and
every row carries its coverage (`holders` out of `devices`, see ADR 0042). The
inventory store exists for every master (it is the classification input), even
when the master serves no blocks.

The verdict is **per device**, not a union: `hsync_client/master_status.py::MasterSyncStatus._classify`
emits one `device_status` row per live device (`pending_here`, `pending_there`,
`held`), because the union answers "does any device hold this?" while a front-end
has to answer "is every device converged?". A file only one device holds is in
sync for that device and still pending for the others.

When it cannot classify yet it emits `sync_pending` with the counts: `devices`
of `expected` inventories are published. A live session that has not committed
its snapshot
(`hsync_client/p2p_inventory.py::P2PInventoryStore.published_session_cids`) is not a device
view, so a partial group never produces a file verdict — `reason="no_device"`
only when nobody is there (`expected == 0`) and `reason="awaiting_inventory"`
otherwise.
`P2PInventoryStore.set_change_callback` re-runs the pass on every
committed inventory change (join, leave, frame) and
`P2PWebSocketServer.set_local_change_callback` on every change of the served
share itself — the files a device uploads through the HTTP API included — because
no peer inventory changes when only the master's folder does. A hook that raises
never fails the inventory frame it rides on (`P2PInventoryStore._notify_changed`):
the first failure of an episode is logged with its traceback, the repeats stay at
DEBUG, and the next success — or a newly installed hook — starts a new episode, so
a broken hook stays visible without flooding the log. The served-share
hook drops the cached local listing first (`MasterSyncStatus.invalidate_local`):
without it the pass would classify a folder up to
`master_status.LOCAL_CACHE_TTL_S` old and keep reporting the transfers a finished
cycle already applied, until some unrelated inventory change woke it. The drop
bumps a generation too (`MasterSyncStatus._local_gen` under
`MasterSyncStatus._local_lock`): `MasterSyncStatus._local_listing` compares it
after its scan, so a change reported *while* the worker walks the share is not
answered by the pre-change listing the in-flight scan would otherwise cache — the
listing stays uncached and the pass that change requested rescans. Independently
of those events the worker re-runs a pass every
`master_status.CLASSIFY_INTERVAL_S` — the same bound as the slave's
`hsync_client/constants.py::RESYNC_DEFAULT` safety net — while at least one
session published its inventory (`MasterSyncStatus._has_published_device`), so a
lost watcher event or inventory frame cannot freeze the reported verdict; with
nobody published the wake is skipped, because the join itself wakes the role.
Passes are
coalesced to one per `master_status.MIN_INTERVAL_S` and executed off the caller's
thread; the local listing is reused for `master_status.LOCAL_CACHE_TTL_S` between
changes. A pass **never emits**
`preview_start`/`preview_end`, not even when the front-end asked (`PREVIEW` on
stdin): those events are the front-end's own preview-cycle contract, and a
serving node answering them consumed the desktop's confirmation state — it then
showed a summary with the classification's counters and never sent the `SYNC`
that ends its dry run. Every pass brackets itself with the **serving-side** pair
instead (`hsync-common/hsync_common/protocol/events.py::UiEventName.status_pass_start`):
`hsync_client/master_status.py::MasterSyncStatus.run_now` emits `status_pass_start` before the
classification and `status_pass_end` after it, whatever the outcome, so a
front-end renders the comparison and settles its summary without inferring the
end of a burst and without touching the preview confirmation. Cost: see
[benchmarks.md](benchmarks.md).

The pass also classifies **empty directories**
(`hsync_client/empty_dirs.py::empty_dir_states`, shared with the preview): they travel as
their internal `.hsynckeep` sentinel, which carries no content to compare and
stays out of the per-file rows and the per-device backlog, so their own verdict
is emitted as a `dir_status` row under the directory’s path. The marker only
*suggests* emptiness: one is created whenever a directory is momentarily empty
(a copy materialises the directory before its files, a peer creates it before
downloading into it), so the rule reports a directory only when it is empty on
**both** sides — from the listings and from the local tree on disk (a
subdirectory is content too) — and the bucket root has no row. Reporting a
populated directory was what made a fully synchronised folder read “To sync” on
every ancestor.

The markers themselves are kept honest by the P2P watchers:
`hsync_client/p2p_websocket.py::P2PMasterFileEventHandler.on_created` and
`hsync_client/p2p_websocket.py::P2PSlaveFileEventHandler.on_created` drop the
parent’s marker when an entry appears (`sync.prune_parent_sentinel`), and the
slave’s requested-dir path (`P2PSlaveFileEventHandler._create_dir_on_master`)
keeps its own. A marker is per-device: neither watcher propagates its deletion
(`BaseFileEventHandler.on_deleted`, `P2PSlaveFileEventHandler.on_deleted` — the
slave only drops it from the published inventory), because a peer’s
`.hsynckeep` delete also removes the now-empty directory on a serving master.

On the serving device those watchers are the *only* writer of these invariants, so
an event the kernel drops (`fs.inotify.max_user_watches` exhaustion, a burst, a
polling fallback that misses a change) leaves a sentinel or a deletion marker
stale with nothing to repair it: the slave cycle does not run there, and the peers
act on what the master advertises. The serving stint therefore runs a purely local
pass, `hsync_client/master_maintenance.py::local_reconcile`, started by
`hsync_client/p2p_handler.py::_run_as_master` and stopped by
`hsync_client/p2p_serving.py::_stop_p2p_serving` (idempotent on both sides, so the
one-second rendezvous re-entry neither duplicates nor loses it): once at start and
then every `CONFIG["RESYNC"]` seconds — the `hsync_client/constants.py::RESYNC_DEFAULT`
safety net the peers honour, so `0` disables local repair everywhere. It transfers
nothing (no listing comparison, no remote marker fetch) and replays only what a
cycle keeps true locally: `sync._cleanup_partial_files` for abandoned transfer
artifacts, `sync.mint_missing_base_deletions` for a tracked path the disk no longer
has — the marker inherits the base clock and is ticked by this device, so it
dominates the version the peers pinned, and the sync cycle calls the same mint with
its remote listing to inherit a peer's clock when that copy is byte-identical to
the base — `sync._retain_merge_bases` against the ignore-agnostic snapshot, and
`sync.ensure_hsynckeep_files` for the sentinels. A failing pass is contained (the
first failure of an episode carries its traceback, the repeats stay at DEBUG) and
never ends the stint.

**Combined mDNS + rendezvous (`HybridRendezvous`).** With a rendezvous configured
both sources run against one `PeerManager` (built once via
`RendezvousPlanState.create_peer_manager` and injected into both plans at
`start`). Consequences handled by that shared state:

- **Presence once**: `wait_for_rendezvous` blocks on the shared condition; the
  mDNS child owns the presence pair (`emit_rendezvous_status`), the rendezvous child
  contributes the rendezvous log (`log_peer_count`).
- **One "started" line**: the plan `start` takes a keyword-only
  `announce_started`; the hybrid passes `announce_started=False` to both children
  and logs `P2P rendezvous started (mDNS + discovery servers)` itself, so only the
  hybrid emits a start line: the mDNS child (and a fan-out child) stays silent.
  The hybrid also
  injects its one `PeerManager`, so `MultiRdvRendezvous.start` accepts
  `peer_manager` like the single-source plans do.
- **Per-source failure isolation**: a rendezvous that cannot confirm the node's
  identity is disabled on its own
  (`RdvRendezvous.source_disabled`, ADR-0045) — its lease loop stops, the
  node is never contacted again (not even for the departure frame), and a
  structured warning (`source="rendezvous"`, `reason="untrusted"`) is published.
  The wait never raises for it: the mDNS source keeps the group discoverable, so
  there is no fatal rendezvous error and no fatal exit branch in
  `run_p2p_mode`. An *unreachable* node is not disabled — it is retried at the
  `rdv/1` cadence with a transient warning (`reason="unreachable"`).
- **Readiness** is the AND of the sources that can still carry traffic:
  `endpoint_published()` requires the rendezvous's endpoint register (mDNS has no
  separate step), bounded by `READINESS_ENDPOINT_TIMEOUT_S`, and skips a disabled
  source, which can never publish.
- **One peer entry per CID**: `add_peer` merges a peer seen by both sources —
  each source owns its candidate list (`Peer.endpoints_by_source`, so a source
  that changes its addresses drops the old ones instead of accumulating) and
  `Peer.endpoints` is their stable deduplicated union (a repeated heartbeat is
  not a change; mDNS supplies the interface addresses, the rendezvous the
  advertised ones). `Peer.capabilities_known` stops the
  rendezvous relay, which carries
  no capability flags, from clearing the TXT capabilities (`compression`,
  `delta`, `peer_download`) that mDNS advertised. Both sources relay the same
  election advertisement, so the election sees one candidate set.

`MdnsRendezvous.wait_for_rendezvous` is the single owner of the display-ready presence
pair (`hsync_client/presence.py`): `total = 1 + alive mDNS peers`, `connected =
1 + WS clients connected` (as master, via the WS-server provider wired by
`p2p_handler.run_p2p_mode`; as slave, from the master's advertised
`connected` TXT value). The pair is emitted as the `peers` UI event (schema v2)
on change, and the operator-facing status log uses three states: `Discovered N
peer(s)`, `No other peers discovered - N client(s) connected`, or `No other
peers discovered - this client is alone`. The master re-registers its mDNS
record whenever the WS count changes (`MdnsRendezvous.set_connected_clients`), so
slaves observe presence without a server round-trip. The WS-server provider and
the `set_clients_changed` callback are wired by `p2p_handler.run_p2p_mode`
**before** `_run_as_master` starts serving: wiring them only afterwards would
let the master advertise `connected=0` and miss a client that connects while it
is serving, leaving slaves reading a stale `0` (a `1/N` count with both peers
connected). Because the rendezvous loop that owns the `peers` event is blocked
inside `_run_as_master` while serving, the master re-emits its own pair on every
join/leave through `p2p_handler._emit_master_presence(count, peer_manager)`
(called from the `set_clients_changed` callback): `total = 1 + max(alive peers,
connected clients)`, `connected = min(1 + clients, total)`, so a two-node group
reads `2/2` even before the mDNS peer entry catches up with the WS join.
Symmetrically, the rendezvous loop is also blocked for the whole WebSocket run
while a slave is connected (`p2p_handler._run_as_slave`), so the slave re-emits
its own pair once the link is live through
`p2p_handler._emit_slave_presence(peer_manager)`: `total = 1 + alive peers`,
`connected = 1 + max(master advertised count, 1)` (a live WSS link proves the
master is reachable). Without it a connected slave kept the `1/N` pair it
emitted before connecting, since the master's TXT count lags the join.

The wait is **event-driven**, not a fixed sleep: `PeerManager` keeps a
generation counter + `threading.Condition` (`_change_generation` /
`wait_for_change`) signalled on peer add/remove, local `server_ready` flip,
election-relevant field changes, and rendezvous-relevant metadata updates
(address/port, HTTPS/fingerprint, `connected`, capabilities). Heartbeat-only
`last_seen` refreshes do **not** signal. `wait_for_rendezvous` blocks on
`PeerManager.wait_for_change(timeout)` instead of `time.sleep(timeout)`. A
peer already advertising (or a master flipping to `server_ready`) therefore
wakes the loop in mDNS time (~1 s) rather than after the full
`RENDEZVOUS_TIMEOUT` window (default `0` = wait indefinitely, matching the
server-mode default of retrying an unreachable server forever). With no
change the wait still blocks for the full window, so the polling cadence is
unchanged in steady state.

### Failover & staleness sweep

Election is also re-run by a **periodic staleness sweep**, so a hard-crashed
master (no mDNS goodbye, no further announce) is replaced even in a two-node
group where no further peer event would otherwise arrive:

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `LivenessSource` | `hsync_client/p2p_peer_models.py::LivenessSource` | a **slotted** dataclass for one source of liveness evidence in **its own unit**: `seconds` for a heartbeat (a clock stamp against a duration), `samples` for a discovery server (the answered-sample generation that drew the peer, against a window of answered samples) plus a **lease** — how long that evidence stays valid without a new answer, because a node that went away must not hold a dead peer forever |
| `Peer.note_evidence` / `Peer.evidence` | `hsync_client/p2p_peer_models.py::Peer.note_evidence` | the stamp a source wrote for a peer; the record keeps one entry per source, so a peer seen by an announce *and* by a sample is held by both |
| `PeerManager._is_peer_alive` | `hsync_client/p2p_peers.py::PeerManager._is_peer_alive` | liveness = **any** source holding the peer: the heartbeat window, an answered-sample window inside the source's lease, the WebSocket mark (`_connected_cids`) or the relay tunnel mark (`_relay_cids`) |
| `PeerManager.register_source` / `advance_source` | `hsync_client/p2p_peers.py::PeerManager.register_source` / `hsync_client/p2p_peers.py::PeerManager.advance_source` | a rendezvous server declares its sample window and lease when it starts and renews both once per **answered** sample; a refused or unanswered query renews nothing (no information about any peer) |
| `PeerManager.forget_source` | `hsync_client/p2p_peers.py::PeerManager.forget_source` | drops a source and the evidence it contributed, then re-runs the sweep and the election: called when a source is disabled for good (an untrusted node), so the peers it introduced are not kept alive on evidence that will never be refreshed |
| `PeerManager.mark_relay_tunnel` | `hsync_client/p2p_peers.py::PeerManager.mark_relay_tunnel` | the relay data plane as evidence: the node pairs a session only for a target with a listener, so an open tunnel holds the peer while it is open |
| `PeerManager.mark_peer_connected` / `mark_peer_disconnected` | `hsync_client/p2p_peers.py::PeerManager.mark_peer_connected` / `hsync_client/p2p_peers.py::PeerManager.mark_peer_disconnected` | feed the WebSocket-authoritative liveness signal (set by the master's WSS admission/release and by the slave around its WSS connection) |
| `PeerManager.is_wss_connected` | `hsync_client/p2p_peers.py::PeerManager.is_wss_connected` | lock-guarded query on `_connected_cids`; used by the listener's goodbye grace |
| `HsyncServiceListener.remove_service` | `hsync_client/p2p_mdns_listener.py::HsyncServiceListener.remove_service` | **goodbye grace** (`GOODBYE_GRACE_S`): delay `remove_peer` so an Android heartbeat re-register can cancel it (covers slave<->slave, not only WSS); a live WSS link is still an immediate ignore |
| `PeerManager.reconcile_stale_peers` | `hsync_client/p2p_peers.py::PeerManager.reconcile_stale_peers` | expire peers no source holds any more and re-elect; invoked every rendezvous wake (`p2p_handler.run_p2p_mode`) and on a slave WebSocket drop (`_run_as_slave`) |
| `_validate_peer_timeout_relationship` | `hsync_client/config.py::_validate_peer_timeout_relationship` | enforces `HSYNC_PEER_TIMEOUT ≥ 2× HSYNC_HEARTBEAT_INTERVAL` for the heartbeat source |
| timeout wiring | `hsync_client/p2p_handler.py::run_p2p_mode` → `MdnsRendezvous` / `build_rendezvous_plan` → `PeerManager` | `HSYNC_PEER_TIMEOUT` is the **heartbeat** window (it judges the peers mDNS announces every `HSYNC_HEARTBEAT_INTERVAL`); a rendezvous server's peers are judged by that server's own sample window (`RENDEZVOUS_MISSED_SAMPLES`), so no discovery cadence is encoded in the timeout |
| `RdvRendezvous._source_name` / `RdvRendezvous.start` | `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous.start` | registers one sample source per discovery server (`rdv:<host>:<port>`); `RdvRendezvous._query_peers` advances it on every answered sample and stamps the peers it drew |
| `MdnsRendezvous._record_lock` | `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous` | serializes every record publication (initial register, heartbeat re-announce, in-place refresh, teardown) across the heartbeat thread, the debounced presence timer and the main thread; `stop()` publishes `_running = False` under it so a queued refresh bails instead of racing the unregister |
| `MdnsRendezvous._refresh_service` | `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous._refresh_service` | **in-place** TXT update (`zeroconf.update_service`), never unregister+register: a goodbye would make slaves see a spurious master `remove_service` |
| `MdnsRendezvous._heartbeat` / `_heartbeat_loop` | `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous._heartbeat_loop` / `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous._heartbeat` | liveness heartbeat: a background thread re-announces the TXT record every `heartbeat_interval` (env `HSYNC_HEARTBEAT_INTERVAL`, wired in `p2p_handler.py`) with an incremented opaque `heartbeat` counter. A fresh record (start, network change, recovered interface) is announced in a **burst** first — `MDNS_ANNOUNCE_BURST_INTERVAL` for `MDNS_ANNOUNCE_BURST_COUNT` cycles — because a peer that is already running learns about this node only from an announce |
| `MdnsRendezvous.update_server_not_ready` | `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous.update_server_not_ready` | leadership lease (ADR-0027): on yield, clear the local `server_ready` flag and update mDNS in place without `server_ready`/`connected` |
| yield path | `hsync_client/p2p_handler.py::run_p2p_mode` | when `is_master()` flips false after serving, stop servers **and** revoke incumbency + log `[MASTER YIELD]` (mirrored in Android `LogAction.MASTER_YIELD`) |

**Liveness is evidence from independent sources.** A peer is alive while **any**
source holds it, and it is expired only when every source that had seen it has
positively stopped: absence of evidence is never evidence of absence.

| Source | Unit and window | Holds the peer while |
| --- | --- | --- |
| heartbeat (mDNS) | seconds, `HSYNC_PEER_TIMEOUT` (≥ 2× the announce cadence) | an announce arrived within the window |
| sample (each discovery server) | answered samples, `RENDEZVOUS_MISSED_SAMPLES`, inside the source's `RENDEZVOUS_SOURCE_LEASE_S` | it was drawn within the last N **answered** samples of that server, and that server is still answering |
| data plane — WebSocket | none | the channel is open (`_connected_cids`) |
| data plane — relay tunnel | none | the tunnel is open (`_relay_cids`) |

**Discovery is burst-first.** Both discovery channels start faster than their
steady cadence, which is what a sync start waits for: the
mDNS record is re-announced every `MDNS_ANNOUNCE_BURST_INTERVAL` for
`MDNS_ANNOUNCE_BURST_COUNT` cycles before settling on `HSYNC_HEARTBEAT_INTERVAL`,
and the rendezvous samples run at `RENDEZVOUS_QUERY_BURST_INTERVAL` for
`RENDEZVOUS_QUERY_BURST_COUNT` cycles (`RdvRendezvous._query_interval`) and then at
`RENDEZVOUS_QUERY_ACTIVE_INTERVAL` while no master is known, before settling on
`HSYNC_RENDEZVOUS_SERVER_REFRESH_INTERVAL`. Both bursts stay well inside the
node's per-source budgets (§Auth of `protocol-spec/rdv-1.md`, which states the
sizing rules and the values), and a refusal ends the burst instead of spending
the remaining tokens on it. The rendezvous burst is armed behind
`RENDEZVOUS_QUERY_BURST_JITTER_S` (`RdvRendezvous._arm_burst`): clients behind
one public address share the node's per-IP budget and are usually started
together, so a random offset keeps a household from bursting in lockstep.

A sample source is moved by `RdvRendezvous._query_peers` only when the node
answered: a refused (`rate_limited`, `relay_unavailable`, token) or unanswered
query carries no information about any peer, so it can never expire one — the
window is expressed in answered samples precisely so that a discovery cadence
never has to be encoded in a timeout. Its **lease**
(`RENDEZVOUS_SOURCE_LEASE_S`) bounds the other side of the same rule: evidence
that can no longer be refreshed does not hold a peer either, so a node that went
away — or was disabled for good, which also forgets its evidence through
`PeerManager.forget_source` — cannot keep a dead master alive.
The **WebSocket link is authoritative** for the master↔slave channels: the master marks each admitted slave CID as connected
(`P2PWebSocketServer.set_peer_connection_callback`, wired in
`p2p_handler._run_as_master` **before** the WSS server starts accepting
connections so no admission is missed), and a slave marks the master connected
for the whole `p2p_websocket_client` lifetime (`_run_as_slave`). Disconnect
notifications are ownership-aware: the `SlaveCidRegistry.release` return value
gates the "disconnected" emission so a same-address reconnect never clears a
still-live CID's mark, and `P2PWebSocketServer.stop()` emits disconnects for
every admitted CID before clearing the registry. For the **slave↔slave**
channel (no WSS link) liveness is carried by the **heartbeat**: zeroconf only
re-delivers a TXT record when its *value* changes, so every peer re-announces
its record each `HEARTBEAT_INTERVAL` with an incremented opaque `heartbeat`
counter. mDNS staleness is therefore the **fallback** that detects a hard
crash: a dead peer stops heartbeating and goes stale within `PEER_TIMEOUT`,
without falsely demoting an idle-but-alive peer (the split-brain case).
On the receiving side, `remove_service` applies the **goodbye grace**
(`GOODBYE_GRACE_S`): Android NSD heartbeats re-announce as unregister+register,
so every interval broadcasts a goodbye even for live slave<->slave peers.
The removal is delayed so a following add/update can cancel it; a live WSS
link is still ignored immediately. A true leave expires after the grace
window (or via the staleness sweep on a hard crash).

A slave whose WebSocket drops clears the mark, re-runs the sweep immediately but
only demotes a master whose record is already stale: a transient local-link blip
leaves the incumbent in place, so the surviving peers do not split-brain. A
master that *loses* the election yields immediately and revokes its incumbency
so it is not kept as a "zombie incumbent" (`server_ready=true` while no longer
serving).

### Recovery speed (failover, reconnect, discovery)

Liveness above answers "who is alive"; these rules answer "how fast does the loop
act on it". None of them shortens a window that exists to prevent a false
demotion.

| Symbol | Location | Role |
| ------ | -------- | ---- |
| `MASTER_UNREACHABLE_ROUNDS` / `_note_master_unreachable` / `_reset_master_unreachable` | `hsync_client/p2p_master_connect.py::_note_master_unreachable` | **positive unreachability** demotes the master: after N consecutive selection rounds in which *every* tier failed (tcp probe, punched udp path, relay) the record is removed so the election can pick a live device, instead of waiting for the discovery record to expire (minutes when only a discovery server is configured). Any round that reaches the peer resets the count, so an intermittent peer keeps its record. Logged as `[MASTER UNREACHABLE]`; the demotion itself is silent when a successor exists |
| `_request_immediate_retry` / `_wait_for_rendezvous` | `hsync_client/p2p_handler.py::_request_immediate_retry` | one-shot flag consumed by the next rendezvous wait: a session that ended on a **lost transport** retries at once instead of waiting a whole heartbeat |
| `_session_loss_warrants_immediate_retry` / `RETRY_IMMEDIATE_MIN_SESSION_S` | `hsync_client/p2p_handler.py::_session_loss_warrants_immediate_retry` | a session that died within the minimum lifetime is **flapping**: it keeps the heartbeat cadence, the throttle that stops a full initial sync from looping |
| `HsyncServiceListener._notify_new_peer` + `MdnsRendezvous._announce_for_new_peer` | `hsync_client/p2p_mdns_listener.py::HsyncServiceListener._notify_new_peer` | **discovery is one-sided**: receiving a record proves that peer announced, not that it saw us. A newly discovered peer triggers one in-place re-announce of our own record (`REANNOUNCE_MIN_INTERVAL_S` debounce, `REANNOUNCE_DELAY_S` to leave the zeroconf callback thread), so a newcomer learns about an already-running peer in about a second instead of at the next heartbeat. The node's own record (a browser sees it too) never triggers it |
| `_warn_no_master` | `hsync_client/p2p_handler.py::_warn_no_master` | `no_master` carries `reason`: `no_peers` (no other device is running) vs `no_eligible` (devices are present but none may serve, e.g. every one is `--never-master`). Different causes need different advice |
| `_report_connectivity` | `hsync_client/net_watch.py::_report_connectivity` | "this host has no network" is published as `network`/`offline` and retracted on recovery, so a front-end does not have to present it as "no primary device found" (see `llm-wiki/modules/net-watch.md`) |

Transport tier order stays **sequential** (tcp → punched udp → relay): a parallel
race would spend the punch window on every reconnect.

### Liveness forensics

The two-node churn is diagnosed from four log surfaces, none of which changes
behaviour:

| Line | Source | Answers |
| --- | --- | --- |
| `Peer timed out: <cid>` + `Peer liveness lost: <cid> <source>: …` | `hsync_client/p2p_peers.py::PeerManager.reconcile_stale_peers` | one entry per source that had seen the peer: `unseen for Ns (window Ns)` for a heartbeat, `N answered sample(s) without it (window N)` for a discovery server; WARNING instead when the expired record was the elected master (the churn trigger) |
| `Rendezvous <node> query refused: <error>; next sample in Ns` | `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._query_peers` | a refused sample (rate limit / token) and the backoff it armed; it moves no source, so it cannot expire a peer |
| `Rendezvous <node> sample without the elected master <cid> (N peer(s) drawn)` | `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._query_peers` | the drawn sample omitted the master, i.e. one of the `RENDEZVOUS_MISSED_SAMPLES` misses the window tolerates |
| `WebSocket greeting received in Ns` / `WebSocket handshake completed in Ns` / `WebSocket connection error after Ns` | `hsync_client/p2p_websocket.py::p2p_websocket_client` | how much of the fixed per-frame handshake budget the (possibly relayed) path consumed |

The query loop runs in the lease-loop thread and keeps sampling while a slave
session is active, so a stale record always means *samples stopped arriving*, not
that the session blocked discovery.

## Master server (`p2p_server.py`, `p2p_websocket.py`)

The p2p master mirrors the central server's causal upload arbitration via
`hsync_client/arbitration.py`: the decision is the shared reference
implementation `hsync-common/hsync_common/models/arbitration.py::decide_arbitration`, and the
client module only binds it to the local sync-state store and the master CID
(`hsync-server/hsync_server/arbitration.py` binds the same decision to its per-bucket store).
The `_handle_upload` endpoint arbitrates, then commits: a stale upload is rejected
(`409 superseded`), a tie-break loser is preserved as a conflicted copy
(`409 conflict_lost`), and an accepted upload records the merged vclock
(convergence invariant, ADR-0022 §5). Before the commit the destination is
**re-validated** (`tombstones.destination_mutation_since` against a snapshot
taken when the body started): a destination deleted, renamed away or
deleted-and-recreated while the body streamed is answered `409
destination_changed` and the `.part` is discarded — checked before the
`accepted_conflict_won` move so the conflict dance cannot hide the mutation
(same gate as the central server upload/delta-apply). The `/files` listing and broadcast events attach the
effective causal version to each `FileDict` so slaves run the same causal
matrix on the wire data.

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `P2PServer` | `hsync_client/p2p_server.py::P2PServer` | HTTPS file server (REST mirror of hsync-server) |
| `P2PServerMode` | `p2p_server.py` | explicit `master` or `seeder` route surface. Seeder mode allows health/time and exact-hash `GET /files/download` only; all mutating or unrelated routes are `405`. Health and clock are dispatched before the seeder/master split, so both roles share one implementation of those two routes |
| `P2PInventoryStore` | `p2p_inventory.py` | master-owned SQLite availability index keyed by `(bucket, normalized path, lowercase SHA-256, CID)` with per-session tokens; stale disconnect cleanup cannot delete a newer reconnect session |
| `P2PSourceService` | `p2p_sources.py` | validates count/byte-bounded wantlists, joins inventory holders with live/seed-ready peer snapshots, excludes requester/self by CID (distinct peers may share an IP), matches a holder’s session against every endpoint it announced (a multi-homed peer connects from an interface other than the one it is discovered on), shuffles otherwise-equal candidates, and emits strict source responses. Each candidate carries the seeder's advertised `serve_slots`; a CID without a live capacity advertisement is not a candidate at all (ADR-0030) |
| `/files/sources` | `p2p_server.py` | authenticated-if-key, read-only bounded POST. Wrong buckets are `404`; no-key default-deny mutation policy does not block this read operation |
| `P2PServer` (single aiohttp listener) | `p2p_server.py` | ONE TLS listener for the whole data plane. An `aiohttp` app runs the endpoint mixin on a bounded `ThreadPoolExecutor` (`P2P_SERVER_MAX_THREADS=64`) so the blocking data plane (file IO, sha256, zstd) never blocks the event loop; an `asyncio.Semaphore` of the same size caps in-flight requests so a peer flood cannot grow the executor's unbounded queue. `web.SockSite` + `ssl_context` terminate TLS once and expose one `port` (`port=0` → the real bound port, read from `getsockname()`). HTTP/1.1 keep-alive is aiohttp's; idle connections are reaped after `keepalive_timeout` = `P2P_HANDLER_IDLE_TIMEOUT_S` (300 s). DoS guards: per-IP admission is rate-limited (`TokenBucketLimiter` from `hsync_common.ratelimit`, `P2P_REQ_RATE_*`), a peer holds at most `_per_ip_inflight_cap(active_ips)` in-flight requests (fair-share over the 64 slots: floor `P2P_MIN_INFLIGHT_PER_IP`, ceiling `P2P_MAX_INFLIGHT_PER_IP`). Relayed peers all arrive from the loopback address, so their bucket key is `relay:<cid>` (`hsync_client/p2p_server.py::_admission_key`) instead of `127.0.0.1`: distinct relayed slaves get independent fair shares, and one busy relayed peer cannot starve the others. The CID comes from the `cid` query parameter or the `X-Client-Id` header, which the P2P client sends on every request (`main_logic` `REQUEST_HEADERS`), so requests whose URL has no `cid` are covered too. `_AiohttpTransport._check_progress` aborts a **request body** whose sustained read throughput stays below `P2P_REQUEST_MIN_RATE_BPS` after `P2P_REQUEST_GRACE_S` (response writes are excluded so a compute-bound handler is never mistaken for a trickle) — the per-I/O timeout alone resets on any byte, so this is what stops a trickle from pinning a slot. `client_max_size` is bounded by `MAX_INBOUND_SIZE`, the listen `backlog` is `P2P_SERVER_BACKLOG`, and `_P2PSite` bounds the TLS handshake (`P2P_TLS_HANDSHAKE_TIMEOUT_S`). `configure_role(...)` installs the serving role and `stop_serving()` retires it (503 while not serving) — the WS control plane is refused unless `master` |
| `P2PEndpointMixin` / `_AiohttpTransport` | `p2p_server.py` | the transport-agnostic endpoint logic (every `do_*` dispatcher and `_handle_*`, plus `_check_auth`/`_check_mutation_auth`) lives in `P2PEndpointMixin` and depends only on a low-level HTTP surface (`send_response`/`send_header`/`end_headers`/`wfile`/`rfile`/`headers`/`client_address`/`close_connection`). `_AiohttpTransport` supplies that surface on the listener: `end_headers` prepares a `web.StreamResponse`, `wfile.write` streams the body and `rfile.read` pulls the request body, each bridging the worker thread to the loop via `run_coroutine_threadsafe`. Endpoints keep their exact `Content-Length` framing so keep-alive persists. Every response also emits one DEBUG request line (`<addr> - "METHOD /path?query HTTP/1.1" <status> -`): `_AiohttpTransport.send_response` calls the mixin's stdlib-parity `log_request` explicitly, since aiohttp never invokes the `BaseHTTPRequestHandler` hook — this is what keeps the incoming request (and its query string, e.g. the seeder's `filename=…&sha256=…`) observable at `-v` |
| `P2PWebSocketServer` (control plane route) | `p2p_websocket.py` | WSS event hub served **on the single listener** (no own socket/thread): `handle(request)` is the `GET /api/v1/buckets/{bucket}/events/{cid}` route on `P2PServer`, using `web.WebSocketResponse(heartbeat=30, max_msg_size=WS_MAX_MESSAGE_BYTES)`. Every handshake refusal goes through `_reject_auth` (`hsync_client/p2p_websocket.py::P2PWebSocketServer._reject_auth`): warn + `auth_failed` frame + `close()`, so a new rejection cannot return with the socket still attached. p2p-key auth (`hmac.compare_digest`) with CID validation (`is_valid_cid`); **`p2p/1` capability exchange (ADR-0024)** — greeting/hello/auth frames carry `protocol_version` + `capabilities`; a protocol mismatch on the auth path is a hard fail (`reason: protocol_incompatible`); when no `P2P_KEY` is set the `hello` handshake exchanges capabilities for coherence only (logged `unauthenticated`); the watcher (`start`) broadcasts through the listener loop and `stop` closes every client and clears the registry. The route is the `hsync_common.protocol.p2p.P2P_WS_EVENTS_PATH` SSOT (the slave builds the URI with `p2p_ws_events_path`), and the SQLite inventory calls (`begin_session`/`apply_frame`/`end_session`) are dispatched with `asyncio.to_thread` so they never stall the listener loop shared with the HTTP worker pool. A publish gate (`set_publishing`) is closed by `P2PServer.stop_serving()` **before** the role is retired and bumps a publish epoch that an in-flight broadcast (checked before every send) and a handshake completing after the yield both observe, so a yielded master pushes no event and admits no new client; `stop_serving()` returns the client-close future so `_stop_p2p_serving` waits (bounded) before detaching the shared inventory store. `broadcast` (`hsync_client/p2p_websocket.py::P2PWebSocketServer.broadcast`) pushes only to the websockets already in `_clients` and returns early when the set is empty — a websocket joins it after the awaited auth reply — so events are never queued for a slave that is still handshaking. A master-side change that lands between a slave's initial-sync listing and its admission is therefore not an event: the slave closes that window itself with one reconcile cycle right after the handshake (`hsync_client/p2p_websocket.py::_p2p_catchup_sync`, a task so the reader keeps draining events, once per link), so the recovery no longer waits for the periodic resync (`hsync_client/sync.py::periodic_resync`). A **slave-side** mutation made before the slave's watcher runs — it starts with the event loop, after the initial sync — produces no event either, but a *deletion* is not lost: the next cycle reads the merge base against the disk and mints the offline-deletion marker, inheriting the clock the peer still advertises when the remote copy is byte-identical to the base, so the remote copy is deleted instead of downloaded (`hsync_client/sync.py::_reconcile_tombstones`; pinned at cycle level by `tests/test_sync_local.py::TestDeletionWithNoLiveWatcher`), and the catch-up makes that next cycle immediate. The black-box harness still gates mutations on the slave's `[READY]` marker (`tests/p2p_helpers.py::_wait_for_slave_events`; `tests/test_bb_p2p_tree_delete.py::TestTreeDeleteConverges` waits for it before deleting) so a propagation test measures propagation, not the recovery path. A path the device has listed is covered even without a base: the cycle records the agreement whenever the two sides' hashes match, and when the file disappears between the local scan and the comparison the listing itself is the witness — the marker inherits the advertised clock and the remote copy is deleted in the same pass (`hsync_client/sync.py::_local_hash_index`). Only a path this device has **never listed** stays a download: "not present locally" is not a deletion without a witness (add-wins) |
| `_handle_patch_permissions` | `p2p_server.py` (PATCH route) | metadata-only chmod from a slave: `PATCH /files/permissions?filename&permissions&cid` applies the sanitized mode to an existing file (owner rwx floor via `set_permissions_on_dir` for dirs; no file bytes cross the wire), attributes the resulting IN_ATTRIB to the slave (`_mark_origin`, the shared validity+authentication gate for `mark_inbound_origin`) so the master's watcher re-broadcasts the change to the other slaves. Mirrors the central server's `PATCH …/files/permissions` |
| `_handle_rename` | `p2p_server.py` (PATCH route) | `PATCH /files?src&dst&cid[&expected_sha256&mtime&permissions]` — the zero-byte move, same contract the central server serves (ADR-0044). Confines both endpoints (`resolve_within(..., resolve_final=False)`) and refuses `dst` when it exists (`409`, never an overwrite), an `expected_sha256` that no longer matches the source (`409`, the slave falls back to an upload), an invalid digest/mode/mtime (`400`) and a missing source (`404`). On success the master renames, carries the stored merge base to the new path (`sync_state.move_base`, no clock tick), applies the advertised mode/mtime (far-future clamp), keeps the vacated parent alive with a `.hsynckeep` sentinel (`_ensure_sentinel_in_parent`) and answers `{info, file, version}` (`version_info_for_path`) so the slave records the same base. The source's tombstone is minted by the master's own watcher (`on_moved` → `_on_deleted`) and the `renamed` broadcast carries the slave's CID for echo suppression |
| `_handle_list_dirs` | `p2p_server.py` (GET route) | `GET /dirs` returns `[{"path", "permissions"}]` for every non-hidden, non-symlink directory (shared `hsync_common.listing.iter_dir_entries`) — mirrors the central server so the client's download-only directory-permission converge (`converge_directory_permissions`) works identically in both modes |
| `_create_dir_on_master` (permissions param) | `hsync_client/p2p_websocket.py::_create_dir_on_master` | `POST /dirs` gains an optional `permissions` query param: the slave's directory-chmod propagate (`_propagate_dir_permission_change`, `_last_dir_mode` dedup map) reuses the endpoint to push the new mode; the master applies it and re-broadcasts |
| `_handle_create_dir` parent marking | `hsync_client/p2p_server.py::_handle_create_dir` | `mkdir(parents=True)` also creates every missing ancestor of the requested path, and the master's recursive watcher fires a create event for each. `_handle_create_dir` marks **every missing ancestor inside the bucket** (plus the leaf, only when it does not already exist) with `mark_inbound_origin` before the mkdir, so those synthetic create events carry the slave's CID: without it they would be logged/broadcast as local creates and the slave could never echo-suppress them (`[REMOTE CREATE]` lines on the slave side).  Ancestors above the bucket root are never candidates. After the mkdir it also creates the empty-dir sentinel (`ensure_sentinel`) — the serving role's local pass reaches it only at the next resync interval — and emits `dir_status` `synced` for the directory: this request path is the only apply a master performs, and the peers' empty-directory verdict matches that sentinel identity |
| `_StreamingMultipartParser` | `hsync_client/multipart.py::_StreamingMultipartParser` | streaming upload parsing (extracted to `multipart.py`) |
| `_handle_upload_status` | `hsync_client/p2p_server.py::_handle_upload_status` | `GET /files/upload-status` — reports `.part` size for resume (mirrors central server `get_upload_status`); returns `complete`/`resumable`/`new` + offset |
| `_handle_upload` (offset) | `hsync_client/p2p_server.py::_handle_upload` | resumable upload: `offset > 0` appends to `.part` in `"ab"` mode (size validated); incomplete uploads return `202` with the new offset; compressed + offset rejected. The handler is an orchestrator over `_admit_upload` (413 space gate), `_open_upload_destination` (untrusted-path resolution + writer setup), `_close_upload_stream` (zstd flush + fsync), `_maybe_partial_upload_response` (202) and `_finalize_upload` (arbitration + conflict copies + commit + sync-state record + terminal event). The `201` body carries `version` (`vclock` + `corrected_mtime`, mirroring the FastAPI server) so the uploader records the accepted clock as its merge base (`hsync_client/transfer.py::_record_201_upload`) instead of only its own |
| safe download serving | `P2PEndpointMixin._handle_download` / `_serve_open_file` | opens beneath the bucket with component-by-component `O_NOFOLLOW`, hashes and streams the same descriptor, checks identity/size during transfer, emits canonical `X-Checksum-SHA256`, and treats `Content-Length` as wire bytes. Zstd is selected only after explicit negotiation and is staged in a bounded temporary file; ranges are always identity. A bounded checksum cache (512 entries, keyed `(st_dev, st_ino, st_size, st_mtime_ns, st_ctime_ns)`, invalidated via the same `_same_open_file` identity checks) collapses the 2–3 disk passes per download to one pass + send |
| `_CappedBytesWriter` | `hsync_client/multipart.py::_CappedBytesWriter` | abort uploads whose bytes exceed the effective cap — min(declared size, `MAX_INBOUND_SIZE`) — (decompression-bomb containment) |
| `p2p_delta.py` | `p2p_delta.py` | the four delta endpoints of the embedded master (`GET/POST /files/delta/signatures`, `POST /files/delta/apply`, `GET /files/delta/data`) as thin shells over `hsync_common.delta` (wire shapes, paths and status codes identical to the FastAPI server, pinned by cross-mode fixtures); signature matching runs under its own sub-semaphore (4) so CPU-bound work cannot occupy the global thread cap. Literal payloads are parked in ONE process-scoped temp dir (`hsync-delta-lan-*`, outside `LOCAL_BUCKET` so the sync engine never sees them) and reached only through tokens (single use; shared registry `hsync-common/hsync_common/delta/token_store.py::DeltaTokenStore`, TTL `hsync-common/hsync_common/constants.py::DELTA_TOKEN_TTL`, max 100 live); the dir is removed at interpreter exit by the `atexit` hook `_discard_payload_dir`. **A new process-scoped temp dir must register the same cleanup** — an unregistered one leaks a directory per run, and `tests/test_p2p_delta.py::TestTokenStore::test_process_scoped_temp_dirs_register_their_cleanup` fails as soon as one appears. `POST /files/delta/apply` resolves its target through the shared `_resolve_servable` gate, so an empty/absent `path` is 400 "Missing path parameter" like the other LAN file endpoints, and re-validates the destination right before the final move (`destination_mutation_since`, see data-models.md): the base-sha race check covers a *changed* base, this covers a base *removed or replaced* during the apply, answered 409 `destination_changed` |
| `P2PMasterFileEventHandler` | `hsync_client/p2p_websocket.py::P2PMasterFileEventHandler` | master-local FS changes → broadcast; logs every event with the originator CID (via `peek_inbound_origin`, which does NOT consume the entry) |

Peer-supplied paths on download/delete/rename/upload are validated with
`validate_remote_relpath` and confined with `resolve_within` (no `startswith`
prefix checks — sibling directories cannot bypass confinement).

Uploads to the same destination are **serialized per path**
(`hsync_client/p2p_server.py::_path_lock_for`): a duplicate trigger (watcher + full sync)
racing the master would give the second writer a stale offset and corrupt the
`.part`. When a resumable upload's declared offset no longer matches the `.part`
the master holds (the `.part` is gone because the completing writer renamed it,
or a duplicate writer appended bytes), the incoming body is consumed and
discarded and the master answers `202` with the true offset
(`hsync_client/p2p_server.py::_send_resync_response`) — it never 400s and deletes, so the
peer re-probes `upload-status` and resumes (or restarts) instead of losing the
partial progress. The client mirrors the contract: a `202` on the standard
upload branch is a retryable outcome that re-probes and resumes, and the
terminal `transfer_failed` is published once the retries are exhausted
(`hsync_client/transfer.py::_upload_file_attempt`).

The artifact a received upload appends to is named by `transfer_sidecar`
(`hsync-common/hsync_common/transfer_paths.py::transfer_sidecar`) in both
`hsync_client/p2p_server.py::P2PEndpointMixin._open_upload_destination` and
`hsync_client/p2p_server.py::P2PEndpointMixin._handle_upload_status`: a 255-byte
filename keeps a bounded `.<digest>.part.part` sibling, so the first chunk, a
resumed chunk and the status probe all resolve the same path where `<final>.part`
could not exist.

**The serving role reports its own transfers** on the structured UI-event
channel, so a client that starts first (and is therefore the master) shows the
same activity the syncing side always showed: `progress` samples while it
streams a file to a peer (`hsync_client/p2p_server.py::_write_served_chunk`) or a
parked delta payload (`hsync_client/p2p_delta.py::handle_delta_data`), samples while it
receives a peer's upload or delta-apply (`hsync_client/progress.py::ProgressWriter`), and one
terminal `transfer` per committed file (`hsync_client/progress.py::emit_completed_transfer`,
file size). `op` follows the local direction — served bytes are an `upload`, a
push received from a peer is a `download`. A serve that aborts mid-stream (the
peer goes away, the file changes under the reader, a socket error) emits the
terminal counterpart `transfer_failed` (`hsync_client/progress.py::emit_failed_transfer`) with
`op="upload"`, so the Desktop resets the row instead of leaving a bar frozen at
its last sample. The same rule covers the delta payload
(`hsync_client/p2p_delta.py::handle_delta_data`) and the **receiving** side: an
incoming body that does not commit (an exception, a checksum rejection, an
arbitration refusal, a duplicate identity) ends with exactly one
`transfer_failed` with `op="download"` (`hsync_client/p2p_server.py::_handle_upload`
owns it through `_UploadContext.fail_reason`/`terminal`). A `202` resync/partial
answer publishes nothing: the peer continues the same transfer. A rejected
delta-apply is a fallback, not a failure — the sender retries as a full upload in
the same attempt, whose samples re-open the row; only the sender's exhausted
retries publish the terminal event, and the panel's stale-row re-ask resolves the
receiver if the fallback never starts.

**A compressed serve streams the frame and reports the file scale.** The branch
produces the zstd frame straight into a chunked body
(`hsync_client/p2p_server.py::P2PEndpointMixin._handle_download`): its length is
unknown until it has been produced, so there is no wire total to report and
nothing is staged on disk. The bar therefore counts the **source bytes read**,
which is exactly what the receiver measures once its echo lands; the serving
row is an upload, so the Desktop clamps it at 99% and the terminal `transfer`
event (always the **file** size) closes it. A peer's first cycle has no echo,
and the local figure is what keeps a bar visible then. The identity and range
branches report the file size too (the range one anchors at the resume offset).

Samples use the best-effort
non-blocking emitter path (`hsync_client/events.py::EventEmitter.emit_progress`), so a slow
consumer can never stall the server's worker threads; the terminal events keep
the lossless path. Covered by `tests/test_p2p_server_progress.py`,
`tests/test_p2p_delta.py` and the black-box
`tests/test_bb_p2p_master_progress.py`.

**An upload-only run reports who will actually receive the file.** A device
that is itself `upload-only` ignores remote-origin events, so its copy never
arrives; "sent" alone would therefore claim a delivery that does not happen.
`sync()` takes an optional `peer_direction_provider` (supplied by
`p2p_handler.run_p2p_mode` from the live `PeerManager`, master and self
excluded) and, for an upload-only cycle, adds `send_accepted` and `send_ignored`
to `sync_complete`: the master always counts as accepting (it stores the upload),
a `download-only`/`bidirectional` peer accepts, an `upload-only` peer ignores.
The keys are absent on any other direction, so a front-end never sees a fake
zero. The desktop renders the split as *"Inviato: N · ricevuto su X dispositivi ·
Y in sola invio non lo ricevono"*.

**The receiver reports the bytes it stored, and the sender keeps its own
counter as the fallback.** A sender knows only what it handed to its transport;
the receiving side knows what it stored, so each direction publishes
`file_progress` frames and the sender renders them, standing its local counter
down *while the frames keep arriving*
(`hsync_client/progress.py::note_delivery_progress`,
`hsync_client/progress.py::DELIVERY_HOLD_SECONDS`):

- a peer's **upload** is reported by the master on the uploader's own session
  (`hsync_client/p2p_server.py::P2PServer._upload_progress_echo` →
  `hsync_client/p2p_websocket.py::P2PWebSocketServer.send_to_sync`), and the uploading
  slave applies it (`hsync_client/p2p_websocket.py::_apply_master_progress`);
- a master's **serve** is reported by the receiving slave, which forwards the
  bytes it stored up its session (`hsync_client/transfer.py::_download_delivery_echo`
  → `hsync_client/p2p_inventory_publisher.py::P2PInventoryPublisher.report_received`; only a
  canonical-master download echoes — a seeder-served one has nothing the master
  serves), and the serving master applies it
  (`hsync_client/p2p_websocket.py::_apply_slave_progress`) only for the serve *that
  peer* requested: the registry is keyed by `(rel, cid)`
  (`hsync_client/progress.py::note_serving` / `mark_delivery_if_serving` /
  `stop_serving`), so a concurrent serve of the same file, another peer's frame, or
  a stale one cannot drive the row.

The echo is an **upgrade, never a dependency**. The control WebSocket is opened
only after a peer's *initial* sync ("Initial sync complete, connecting to
WebSocket…"), so the whole first cycle uploads with no bound CID and the master's
`send_to_sync` finds no socket; a reconnect, a relay pause or a lost terminal
event does the same later. Every upload/serve therefore owns a local reporter
that feeds the row from the first chunk (the wire size for a compressed payload),
and the mark expires after a few echo intervals so a stopped echo hands the row
back instead of freezing it. The **delta-apply** endpoint publishes no echo at
all: its sender reports the literal payload it streams and the receiving master
counts the same bytes against the `payload_size` carried in the delta metadata,
so both rows share one scale.

The frame is defined once in `hsync-common`
(`hsync-common/hsync_common/protocol/transfer_progress.py`, schema
`protocol/p2p/wss-schema.json`, fixture `p2p-wss-file-progress`).

**The tiers are tried in order: TCP candidates, the direct (punched QUIC) path, then the
relay.** `hsync_client/p2p_handler.py::_connect_to_master` probes the advertised `tcp`
candidates (host/LAN first), then `hsync_client/p2p_master_connect.py::_direct_master_endpoint`
punches the peer's `udp` counterpart through the process data socket, and only then
`_relay_master_endpoint` asks the node for a tunnel. A tunneled path (direct or relay) is
addressed and displayed exactly like the relay's: the transport dials a loopback endpoint
while the operator keeps seeing the master's own address, and the RTT/endpoint-guard
semantics are the tunnel's (no meaningful RTT, no reconnect on an endpoint change). Both
tunnel kinds are data-plane liveness evidence (`PeerManager.mark_direct_tunnel` /
`mark_relay_tunnel`), so a peer whose discovery samples go quiet is still held by its open
tunnel. `hsync_client/config.py::get_p2p_quic`-driven kill-switch (`--p2p-quic/--no-p2p-quic`,
`HSYNC_P2P_QUIC`): off means no udp candidate is published, no probe runs and no direct
tier is attempted — the TCP and relay tiers are unchanged.

**One data socket, one owner.** `P2pUdpSocket` publishes a port, and whoever serves or dials
from it (`DirectAcceptor`, `DirectTunnel`/`DirectDialer`) *adopts* that exact socket
(`take_socket`); the manager keeps the port and the observation published while it is
owned (`_open_locked` refuses to bind another one) and only forgets them when the owner
reports back with `released`, which is the point where the lease loop publishes the next
role's socket. That is what makes a role change or a network change correct: the port
a peer was told about is the port that actually answers.

**The relayed data plane is addressed by a loopback endpoint** the dialer binds
once (`hsync_client/p2p_tunnel.py::LoopbackTunnel.bind`): every accepted TCP connection
is framed onto the tunnel's single relay session
(`hsync_client/p2p_tunnel.py::LoopbackTunnel`), so the REST client and the WebSocket keep
their pooled connections on that port and one tunnel spends one
`relay_connect`. The endpoint never moves — a tunnel that
loses its QUIC session **re-pairs underneath the same port**
(`hsync_client/rdv_relay.py::RelayDialer._hold_session`, immediate on a drop and then at
`RELAY_RETRY_BACKOFF_S`, or the `retry_after` the node asked for when it refused
the attempt), because re-binding a new port would strand every pooled connection
(and any request in flight) — the peer sees that as an SSL EOF. A tunnel that
exists but is repairing its session is therefore **kept and waited for**, not
replaced (`hsync_client/rdv_relay.py::RelayDialer.wait_session` from
`hsync_client/p2p_master_connect.py::_relay_master_endpoint`, which waits only while
`RelayDialer.repairing` is true and never on a tunnel whose last attempt the node
refused), and the cycle simply reports no endpoint when the wait expires.

The tunnel mechanics are **transport-agnostic** (`hsync_client/p2p_tunnel.py`):
`LoopbackTunnel` owns the loopback listener, the substream multiplexing and the
keepalive; `bridge_stream_to_local` is the serving-side mirror (lazy local dial,
CLOSE back on failure, a closed id never re-opened); `TunnelSession` is the only
thing a transport must provide (`open_stream` → one paired duplex stream, plus
`close`). The rendezvous relay implements it in
`hsync_client/rdv_relay_transport.py` (QUIC connection or pinned TLS/TCP
connection, `relay_connect`/`relay_attach` frames, refusal codes) and adds only
the rendezvous pairing, the `relay_ping` control stream and the trust checks.

`RelayDialer.alive` says the tunnel exists, `RelayDialer.session_up` that it can
serve now; `FailoverRelayDialer` exposes the same members for its winning tunnel,
so the caller speaks to one contract whatever the number of discovery servers.
A relayed slave still caps its transfer pool at
`hsync_client/constants.py::MAX_CONCURRENT_TRANSFERS_RELAY`
(`hsync_client/p2p_serving.py::_apply_relay_transfer_tuning`) so a burst does not swamp the
single session's flow-control window. The value in force before the cap is
remembered and restored when a direct path is chosen again
(`hsync_client/p2p_serving.py::_restore_relay_transfer_tuning`), before the RTT refresh —
necessary because autotune re-derives `MAX_CONCURRENT_TRANSFERS` only when it
manages that key (a CLI/env override or `--no-autotune` would otherwise keep the
relay value on the fast path).
Independently, the shared HTTP session retries a **dropped connection** for
idempotent methods only (`hsync_client/utils/http.py::_retry_policy`): one dead keep-alive
socket no longer fails a whole comparison, while an upload (POST) is never
replayed blindly.

The reconcile action `transfer.delete_file_remote` speaks **both transports'
DELETE contracts**: form fields (`filename`, `cid`) against the central server
and query params (`path`, `is_dir`, `cid`) against the p2p master
(`p2p_server._handle_delete` reads only the query string). Sending the wrong
shape makes the master answer 400 and leaves the stale remote copy in place; the
branch is driven by
`CONFIG["P2P_MODE"]` and covered by `tests/test_transfer_delete_remote.py`.
**Delete/rename/symlink endpoints use `resolve_final=False`**: the final
component is never dereferenced, so deleting/renaming/replacing a link acts on
the LINK entry, never on its target (with the default full resolve, deleting a
link deleted the target file on the master and the broadcast propagated the
data loss to every peer). Presence checks are dangling-aware
(`is_symlink() or exists()`): a dangling link is a real directory entry. The
`/files` listing and `/files/download` handlers additionally skip/refuse file-symlinks
whose target escapes `LOCAL_BUCKET` (`is_safe_symlink_target`): a slave must
never be able to dereference `secret -> /etc/passwd` through the master and
learn its hash (listing) or content (download). The listing itself is **streamed**
as a chunked JSON array (`P2PEndpointMixin._handle_list_files`, path order): the
master holds O(fanout + one entry) instead of the whole listing in RAM, and the
slave (`hsync_client/sync.py::get_files_remote`) sorts the collected entries by `mtime` to keep
the oldest-first priority. The walk, the hidden/ignored filters, the
symlink-confinement check and the entry dicts come from the shared
`hsync-common/hsync_common/listing.py` (`iter_bucket_entries` / `file_entry` /
`symlink_entry`), so the master and the central server publish identical
listings. The transport helpers
(`P2PEndpointMixin._begin_chunked_json` / `_write_chunk` / `_end_chunked`) frame
the body for the stdlib transport; the aiohttp bridge frames it natively. In-bucket symlinks are listed
as STRUCTURAL entries (`type: "symlink"` with `(filepath, target)`, never a
dereferenced File), so a full-sync download re-creates the LINK on the slave
(`materialize_symlink_local`). Uploads require
a matching `sha256sum` form field (format-validated with `is_sha256_hex`,
verified with `hmac.compare_digest` before the atomic rename), clamp
far-future mtimes (`MTIME_MAX_FUTURE_SKEW_SECONDS`), and cap the bytes landing
on disk at `min(declared size, MAX_INBOUND_SIZE)` — the declared size alone is
not a safe bound against a hostile peer, and uploads with no declared size are
capped at `MAX_INBOUND_SIZE` outright. The `.part` temp file is opened with
`O_NOFOLLOW` (`utils.open_partial_no_follow`), so a raced symlink cannot
redirect the streamed write. Resumable uploads open the `.part` in `"ab"`
(append) mode when `offset > 0`; the existing size must match the declared
offset or the upload is rejected. Incomplete uploads (total bytes < declared
size) return `202 Accepted` with the new offset so the client can resume;
complete uploads proceed to SHA-256 verification and atomic rename. Multipart form fields (64 KiB) and part-header
lines (8 KiB) are memory-capped; only the file part streams. Tombstone gossip
POST bodies are size-capped (`MAX_TOMBSTONE_PAYLOAD_BYTES`). The
echo-suppression `cid` on upload/delete/rename is honoured only when it passes
`is_valid_cid` *and* the request is authenticated (`P2P_KEY` set).

## Slave client (`p2p_websocket.py`)

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `p2p_websocket_client` | `hsync_client/p2p_websocket.py::p2p_websocket_client` | connect to master WSS, verify cert fp, **`p2p/1` handshake**: hard-fail on greeting protocol mismatch, auth/hello frames carry `protocol_version` + `capabilities`; `local_capabilities()` is announced, `adopt_remote_capabilities()` applies the auth reply as the authoritative capability source (compression/delta gates). **Readiness threshold**: the local watcher starts before the WS connect, but `[READY]` (`hsync_client/p2p_websocket.py::p2p_websocket_client`) fires only after the handshake completed — a failed auth never reaches it. The link status follows the data plane, not the socket: `connected` as soon as the HTTPS link to the master is established (published with the presence credit before the initial sync, `hsync_client/p2p_handler.py::_run_as_slave`, so a long first transfer is not shown as "connecting" with no role; the WebSocket handshake re-publishes the same state), `connecting` again when that sync fails and the loop retries, and `waiting` when the established link drops (the same state server mode reports for a lost link) — never `connecting`, which is only the pre-connection state — so the front-end clears the stale presence and reports the loss. Every one of these transitions goes through `set_link_status` (`hsync_client/events.py::set_link_status`). The serving master derives its own state the same way, with the data plane as the evidence: `hsync_client/p2p_master_channel.py::_p2p_status` returns `connected` while a WebSocket client is attached **or** while a peer used the served port within `hsync_client/p2p_link.py::MASTER_LINK_HOLD_SECONDS` (stamped by `hsync_client/p2p_server.py::P2PEndpointMixin.do_GET`/`do_POST` through `hsync_client/p2p_link.py::note_master_datapath_activity`, which publishes the transition), else `waiting`; `hsync_client/p2p_handler.py::run_p2p_mode` re-evaluates it on every serving re-entry so the hold expires back to `waiting`. A slave syncs over HTTPS before it opens its socket (and after every reconnect), so without that term the master reported `waiting` — a lost link, for the front-end — for the whole sync; the cycles that move bytes report on the separate `activity` axis (see [`cli-config.md`](cli-config.md#ui-events-eventspy)). **Inbound mutations are scheduled** on the connection's `InboundEventQueue` (`hsync_client/inbound_queue.py::InboundEventQueue`): the receive loop never awaits a download, events for the same path are chained (order preserved, plus `path_lock` inside `download_file`), distinct paths run concurrently under a semaphore sized by `MAX_CONCURRENT_TRANSFERS`, and the outstanding mutations are drained in the connection teardown before the rendezvous loop's full sync. The queue is what keeps a burst from being capped by the transfer an event triggers |
| `P2PInventoryPublisher` | `p2p_inventory_publisher.py` | slave WSS publisher (started for every publishing slave, including dry-run and one-shot; see `hsync_client/peer_roles.py::publish_inventory`): immutable snapshot + bounded pending journal, chunked snapshot/delta frames, one in-flight generation, ACK timeout/retry, and resnapshot fallback on overflow/reject/reconnect. **ACK timeouts never close the WSS**: after a timeout the publisher keeps the socket (its event channel stays flowing) and retries a fresh snapshot after a bounded backoff (`P2P_INVENTORY_ACK_RETRY_MIN_S`..`P2P_INVENTORY_ACK_RETRY_MAX_S`), so a backlogged master still receives this peer's inventory instead of being left `awaiting_inventory` until a reconnect — closing the socket would tear the channel down and force a full resync on both peers |
| slave inventory lifecycle | `p2p_handler.py` | two independent roles, each started by its own key (`hsync_client/peer_roles.py::publish_inventory` / `peer_roles.py::serve_blocks`): `_start_slave_inventory` creates the read-only inventory publisher only while `P2P_PUBLISH_INVENTORY` holds (independent of the dry-run preview phase) and installs the read-only HTTPS seeder role, with its endpoint readiness (`https`/`cert_fp`) and its `serve_slots` capacity on the master WSS handshake only when `P2P_SERVE_BLOCKS` holds. Stops accepting, withdraws that readiness when it served, and drops role-owned publisher/resolver state before becoming master or exiting. Bind/readiness failure degrades to requester-only |
| `P2PSourceResolver` / `P2PSourceTelemetry` | `p2p_sources.py` | count- and byte-bounded master wantlists plus one fresh single-file lookup for realtime events (measured on the LAN burst: the whole peer-offload block costs ~4.3 ms CPU/file and ~47 % throughput when disabled — see `hsync-client/docs/internal/testing.md`. The per-file lookup is one POST, ~1.0-1.1 ms, because `candidates_for(refresh=True)` calls `resolve([file])` even though `resolve` batches up to `P2P_SOURCES_MAX_FILES` identities; micro-batching those lookups (3 ms collection window) produces no resolvable gain at the default 5-way concurrency); immutable candidate maps are passed explicitly. Invalid/auth/pin-rotated CIDs stay disabled for the role session, while transient failures use deterministic cooldown. **Admission control (ADR-0030)**: `acquire_slot`/`release_slot` bound in-flight reads per CID to the candidate's advertised `serve_slots`, waiting up to `P2P_PEER_SLOT_WAIT_S` (2 s) before selecting the master — an expired wait is never a refused attempt. **Ranking (ADR-0030)**: `rank(sources, size=…)` orders by failures, then by `_SourceMetrics.predicted_cost_s` = `rtt_ema + size/throughput_ema` — a predicted transfer time, not a raw rate, so a peer that served a large file cannot outrank a lower-latency one for a small file (with no size the setup term decides). A `busy` (503 + `Retry-After`) is a scheduling signal: it defers the source for exactly that interval (`BUSY_DEFAULT_BACKOFF_S` fallback) without incrementing its failure count or dropping it from ranking; candidate URLs are bucket-bound before TOFU and pinned HTTPS uses fingerprint-only verification |
| `_build_p2p_dispatch_ctx` | `hsync_client/p2p_websocket.py::_build_p2p_dispatch_ctx` | build the P2P dispatch context (echo suppression via the slave handler, no rename-source recovery, inventory observer, source resolver); the `p2p_websocket_client` loop builds **one per connection** and hands it to the connection's `InboundEventQueue`, so the inbound directory dedup cache survives across events (a per-event context would reset the cache and re-log every duplicate `added`/`modified` directory burst as a fresh `[REMOTE CREATE]`/`[REMOTE MODIFY]`) |
| `P2PSlaveFileEventHandler` | `hsync_client/p2p_websocket.py::P2PSlaveFileEventHandler` | slave-local FS changes → upload to master. Realtime operations (uploads, inbound event downloads, deletes, renames) run on a process-wide bounded pool (`_get_realtime_executor:109`, `REALTIME_MAX_WORKERS=8`; lazy singleton from the shared `hsync_client.pools.get_singleton_executor`) instead of one thread per event: long-lived workers reuse their keep-alive HTTP sessions to the master (no TCP+TLS handshake per file) and the parallelism stays predictable; `_start_operation` tracks `Future`s so `wait_pending` can still wait them out gracefully |
| metadata-only touch (slave) | `P2PSlaveFileEventHandler.on_modified` (inotify `mtime` branch) | a content-identical local `utime` is pushed to the master as a metadata-only PATCH (`_propagate_metadata_change` → `PATCH /files/permissions` with the corrected mtime and the effective vclock/version). The slave does not mint a local version for the touch: the PATCH carries the corrected mtime only when a reference measured the clock and the master records neither a raw mtime nor the vclock, so a local mint would only leave the slave causally ahead of an authority that never learned of the change. Gated by `hsync_client/file_event_handler.py::content_unchanged` against the recorded merge base (`sync_state.get_base_hash`): while a writer is still appending the bytes differ from the version the peers hold, so the content path (`on_closed` → upload) owns the change and no version that never corresponded to real content is advertised. The `[TOUCH]` line carries the current on-disk size and folds repeated mtimes (`hsync_client/file_event_handler.py::fold_metadata_touch`) |
| live deletion marker (slave) | `P2PSlaveFileEventHandler.on_deleted` (`hsync_client/p2p_websocket.py::P2PSlaveFileEventHandler`) / `on_moved` visible→hidden | a slave-side file deletion records a **causal tombstone locally** via the shared `_record_deletion_marker` (`hsync_client/p2p_websocket.py::_record_deletion_marker`) before the best-effort HTTP DELETE reaches the master. Correctness never depends on the transport being up: the marker inherits the merge-base hash + clock (ticked by this peer) and drops the merge base, so the next reconciliation deletes the stale remote copy (`delete_remote`) instead of resurrecting it |
| `_p2p_periodic_resync` | `hsync_client/p2p_websocket.py::_p2p_periodic_resync` | thin wrapper around `sync.periodic_resync(p2p_mode=True)` |
| echo suppression | `hsync_client/p2p_websocket.py::mark_inbound_origin`/`hsync_client/p2p_websocket.py::consume_inbound_origin` | `mark_inbound_origin` / `consume_inbound_origin` (TTL `hsync_client/p2p_websocket.py::INBOUND_ORIGIN_TTL`) |
| rename redundancy (inbound + outbound) | `P2PSlaveFileEventHandler.record_inbound_rename` / `is_inbound_rename_echo` + `_record_outbound_dir_rename` / `is_outbound_dir_descendant` | exact `(src,dst)` pair cache (TTL `hsync_client/p2p_websocket.py::is_outbound_dir_descendant`); also matches **descendant** echoes of a directory rename in both directions: inbound (master renamed `ABC -> ABC-123`, slave's watcher echoes children) and outbound (slave renames `ABC-123 -> ABC-123-X`, its watcher emits child `on_moved` events). A single PATCH already renamed the whole tree on the master, so `on_moved` skips the redundant child PATCHes proactively and a 404 from the master is degraded to DEBUG when it matches, else stays WARNING (real divergence). Identifier-suffix guard (starts with `/`) avoids suppressing genuine renames that merely share a path prefix |
| inbound-delete echo | `event_dispatch._apply_delete` (dir / file branches, `hsync_client/event_dispatch.py::_apply_delete`) | a `deleted` event for a path already absent locally is a benign echo (originator removed it / peer delete converged / never existed here): logged at DEBUG, not WARNING. Echo suppression can miss when the master has no `P2P_KEY` (the `mark_inbound_origin` cid gate is a security measure) or when `rmtree` removes a directory's children without individually marking them |
| recursive inbound delete echo | `event_dispatch._apply_delete` dir branch + `P2PSlaveFileEventHandler.record_inbound_delete` / `is_inbound_delete_echo` | before `rmtree`, the confined absolute root path is passed to `EventDispatchContext.record_inbound_delete` (wired in `_build_p2p_dispatch_ctx`). The slave caches the root with a 10 s TTL and its `on_deleted` drops any later delete equal to or under that root (same `/`-suffix guard as the rename echo): those are its own watcher echoes of the rmtree it just applied, not new local deletions — without the cache each would be re-sent to the master where it 404s as a benign echo. Remote mode never installs the callback |
| recursive delete owns its subtree | `hsync-common/hsync_common/deletions.py::begin_tree_delete` / `covered_by_tree_delete`, `hsync_client/p2p_server.py::P2PEndpointMixin._handle_delete` / `_rmtree_converging` / `_reject_inside_tree_delete` | a `DELETE … is_dir=true` closes its tree for the whole removal (module-level TTL'd, bounded registry — the HTTP mixin and the watcher are different objects). While it is open, `POST /dirs`, uploads (409 via `_PathDeletingError`), rename destinations, symlinks, delta applies and inbound materialising events (`event_dispatch.apply_inbound_event`) are refused: content landing inside the tree makes `rmtree` raise `ENOTEMPTY`, and the delete would be abandoned half done (the folder then survives on both sides and the reconcile re-downloads it). `_rmtree_converging` retries a writer that was already past the gate; the window closes in `finally`, so it never outlives the removal |
| a peer's file delete never keeps the emptied directory | `hsync_client/p2p_server.py::P2PEndpointMixin._handle_delete` / `_prune_empty_ancestors` | deleting a file on behalf of a peer (a request `cid`, which includes the tombstone replay after an offline removal) removes the parent directory — and every ancestor the removal emptied — instead of creating a `.hsynckeep` marker. The bytes are parked first with `hsync_client/trash.py::delete_local_file` (ADR 0056), so a peer-requested deletion is as restorable here as a local one. `GET /dirs` publishes every directory on disk (`hsync_common.listing.iter_dir_entries`), so a shell left here advertises the folder back to the peer that deleted it, whose reconcile then re-creates it: the folder returns while its files stay deleted. An *intentional* empty directory carries a `.hsynckeep` and is therefore never empty, so it survives; a delete without a `cid` (local tooling on the endpoint) keeps the marker semantics |
| slave DELETE is never dropped | `P2PSlaveFileEventHandler._delete_on_master` | a 5xx is transient by contract (the master could not complete the removal): the request is retried (`3` attempts, linear backoff) and only reported at ERROR when it keeps failing. A 4xx is not retried (never transient) and stays a WARNING. A dropped DELETE would leave the two peers diverged until the next reconcile, which then re-downloads what the user deleted |
| directory modification never creates | `hsync_client/sync.py::update_dir` (`create=`), `hsync_client/event_dispatch.py::_apply_add_or_modify` | only `added` materialises a directory: `modified` presupposes existence, so a stale one — the `IN_ATTRIB` burst a deletion emits on every directory it empties — must not bring a removed tree back. This is the guarantee that does not depend on the sender's filesystem: ecryptfs (encrypted `$HOME`) delivers that `IN_ATTRIB` while the vacated path is still `stat`-able, before the move-out is observable, so no sender-side guard can be relied on. A lost create is recovered by the reconcile |
| applied directory is not announced | `P2PSlaveFileEventHandler.record_inbound_dir_created` / `on_created`, `EventDispatchContext.record_inbound_dir` | a directory this slave materialised for an inbound event is recorded in `_applied_dirs` (10 s TTL): the watcher's `created` for that mkdir lands after the apply released `mark_receiving`, and announcing it back would report a create the master never asked for — for a stale directory event, the very echo that ratified a resurrection (`[LOCAL CREATE]` + `POST /dirs`). Local housekeeping still runs (sentinel and the `dir_status` verdict); only the announce to the master is skipped |
| create-upload deferral | `P2PSlaveFileEventHandler._schedule_create_upload` / `_cancel_create_upload` / `cancel_all_create_timers` | an `on_created` upload for a non-empty regular file is deferred (`CREATE_UPLOAD_DEFER_S` = `STABILITY_DELAY_ON_CLOSED`) so `on_closed` (`IN_CLOSE_WRITE`, the reliable fd-closed trigger) can cancel it and take precedence with the fast stability re-check; the timer is the fallback for files that arrive already complete with no writer fd (atomic rename / hard-link / `mv` in). `on_deleted` / `on_moved(src)` / shutdown cancel pending timers so stale uploads never fire. Eliminates the duplicate upload-intent/`[UPLOAD]` pair and avoids uploading half-written files. |
| sentinel never uploaded | `P2PSlaveFileEventHandler._handle_file_upload` | a `.hsynckeep` basename is skipped before building the `File` and starting the upload. The sentinel is a per-peer local artifact: the periodic reconcile already excludes it from sync actions in both directions (`sync.py`), each peer maintains its own (`ensure_hsynckeep_files` / `_ensure_sentinel*`), and the directory itself is propagated by the directory event — uploading it only produced a 0-byte `[UPLOAD]` line and a broadcast round-trip. This is the single chokepoint covering every slave upload path (`on_created` deferred, `on_closed`, symlink, hidden→visible). The sentinel is still announced in the inventory immediately (`_publish_sentinel`, from `_ensure_sentinel` and `_create_dir_on_master`): it is what the peers' empty-directory verdict matches, and the next full sync cycle is minutes away |
| escaping symlink refused (slave upload) | `P2PSlaveFileEventHandler.on_created` (symlink branch) | a file-symlink inside the bucket whose target escapes `LOCAL_BUCKET` is skipped (logged `[SECURITY]`) instead of being dereferenced and exfiltrated. An in-bucket symlink is uploaded STRUCTURALLY via `transfer.upload_symlink` (the pair over `POST /symlinks`; the absolute local target is relativized by `hsync_common.wire_symlink_target` before it reaches the wire) — the content-upload path (`_upload_to_master` → `upload_file`) is never used for links. Belt-and-braces: `transfer.upload_file` refuses any symlink whose target escapes the bucket, and the shared watcher (`file_event_handler.BaseFileEventHandler.on_created`) refuses to broadcast a `symlink` event whose target escapes. |

## Peer roles and capabilities (`peer_roles.py`, `capabilities.py`)

| Symbol | Purpose |
| ------ | ------- |
| `peer_roles.serve_blocks` / `peer_roles.fetch_from_peers` / `peer_roles.publish_inventory` | the three participation answers (egress blocks, ingress blocks, metadata egress), each read from its own key (`P2P_SERVE_BLOCKS`/`P2P_FETCH_FROM_PEERS`/`P2P_PUBLISH_INVENTORY`, all default true). Every gate in the client calls one of these — seeder role and `source_service`, `P2PSourceResolver(enabled=)`, inventory publisher, mDNS TXT, rendezvous `capacity`, WSS `serve_slots` — so no call site can invent a fourth meaning |
| `peer_roles.PEER_ROLES` / `peer_roles.peer_role_capabilities` | the `--peer-role` presets as data: `full` (all three), `leech` (fetch only), `seed` (serve + publish, never fetch), `off` (none). The preset is expanded in `config_build` and ANDed with the CLI flags and the environment, so a `--no-*` opt-out always wins |
| `local_capabilities` | runtime-derived capability set advertised on every handshake (always `vector_clocks`, `tombstones` and `index`; `compression`/`delta` when enabled; `publishes_index` while `P2P_PUBLISH_INVENTORY` holds; `peer_download` while `P2P_SERVE_BLOCKS` holds) — shared by remote and p2p transports |
| `adopt_remote_capabilities` | adopts the authenticated peer's capabilities as the session transfer gates (`SERVER_COMPRESSION_ENABLED`/`SERVER_DELTA_ENABLED`) |

## Security: TOFU pinning + persistent identity

| Concern | Code | Notes |
| ------- | ---- | ----- |
| Pin store | `pinning.py` (`PinStore`) | disk-backed `0o600` JSON keyed by `(CID, bucket)`, each value a record `{fingerprint, first_seen}` (the pinned fingerprint and the time the peer was first trusted, so the store is auditable like the known-hosts stores; a repin preserves `first_seen`). Every read-modify-write holds a sibling `.lock` file with POSIX `flock` or Windows `msvcrt.locking`, reloads inside the lock, writes a unique same-directory temp, fsyncs file + parent directory, and atomically replaces. `get`/`set`/`check_and_record`/`remove`/`entries` (sorted `(cid, bucket)`, with `first_seen`, for the CLI). Master and each selected seeder use independent persistent pins; `--p2p-trust` applies to the master only |
| Master trust | common `protocol/tls_trust.py` | `evaluate_tls_trust` under the `P2P_TRUST` policy (ADR-0040), resolved by `resolve_self_signed_policy` from `--p2p-trust` > `HSYNC_P2P_TRUST` > `ask`; `ask` prompts on a TTY, otherwise `pairing_needed` |
| Pin decision | common `protocol/pairing.py` | `evaluate_pin`; refuse on changed fingerprint, emit `fingerprint_changed` |
| Trust messages | `trust_messages.py` | shared SSH-style prose for all stores: `known_hosts_added_message`/`mismatch_guidance` (rendezvous), `known_server_added_message`/`server_mismatch_guidance`/`server_pairing_needed_guidance` (server) and `known_peer_added_message`/`peer_mismatch_guidance`/`peer_pairing_needed_guidance`/`peer_source_changed_line` (mDNS). The peer/host blocks carry the normalized fingerprint and the exact `hsync trust …` commands |
| Trust CLI | `cli.py` (`hsync trust {peer,rendezvous,server} {list,show,add,remove,fingerprint}` + `list --json`) | one namespace for the three pinning transports; `list --json` uses `entries()` |
| Device identity | `identity.py` (`load_or_create_device_identity`) | Syncthing-style: one identity per installation — stable device ID (`device_id` file, CID_PATTERN-valid) + keypair under `HSYNC_DEVICE_DIR` (`default_device_dir`, default `<HSYNC_STATE_DIR>/device`); cached process-wide. The device ID **is** the p2p `cid` (resolved in `main_logic.run_sync`), so pins survive restarts and cert rotation (delete `*.pem`, keep `device_id`) is detected as `[FINGERPRINT CHANGED]`. Keypair itself: `ssl_utils.load_or_create_master_cert` (dir delegates to `identity.default_device_dir`) |
| Instance lock | `identity.py` (`InstanceLock`) | cross-process advisory lock per synced dir (key = sha256 of realpath) in `$HSYNC_LOCKS_DIR`, else `$XDG_RUNTIME_DIR/hsync/locks`, else `<device-dir>/locks`; the primitive is shared with the JSON stores in `_filelock.py` (`flock` on POSIX, one-byte `msvcrt.locking` on Windows, loaded lazily so the module imports on every platform); OS-released on death (never stale); a second process on the same dir is refused with the holder PID in the message. Acquired for the whole run in `main_logic.run_sync`; same-process re-entry is a no-op (CliRunner tests) |
| mDNS name clash | `p2p_peers.py`/`p2p_rendezvous_mdns.py` (`_register_service`) | `NonUniqueNameException` → clear `RuntimeError`: same device identity + same bucket already announced on this host → use a separate `HSYNC_DEVICE_DIR` (different buckets on one host share the identity fine: service name is `{bucket}-{device_id}`) |
| Duplicate identity detection | `p2p_peers.py`/`p2p_rendezvous_mdns.py` (`PeerManager.add_peer` `_is_foreign_duplicate`/`_report_duplicate_identity` `hsync_client/p2p_peers.py::_report_duplicate_identity`/`hsync_client/p2p_peers.py::_report_duplicate_identity`) + `p2p_websocket.py` (`P2PWebSocketServer._admit_slave` `hsync_client/p2p_websocket.py::P2PWebSocketServer._admit_slave` via `SlaveCidRegistry` `hsync_client/p2p_websocket.py::SlaveCidRegistry`) + `p2p_server.py` (`P2PEndpointMixin._reject_duplicate_cid`) | A foreign host presenting our own CID (a cloned `HSYNC_DEVICE_DIR`) is told apart from a legitimate self-rendezvous via the advertised address + cert fingerprint and refused with a `[SECURITY]` error (dedup'd per signature, so mDNS heartbeats don't spam; the memo is bounded FIFO to `hsync_client/p2p_peers.py::_DUPLICATE_IDENTITY_MAX_SIGNATURES` signatures, so a clone minting addresses/fingerprints cannot grow it without limit). The master's `SlaveCidRegistry` reserves every admitted slave CID atomically (no check→reserve race). The WSS admission refuses only the master's **own** CID (`auth_failed("cid_conflict")`): a same-CID reconnect from **any** source address replaces the superseded binding and closes the old socket, because the device identity is stable across a network/IP change and at most one live session per CID is what protects causality (mirrors the central server's `_register_client`). A cloned `HSYNC_DEVICE_DIR` then shows up as repeated different-address takeovers and is reported as a duplicate identity (thrash detection) while the legitimate device keeps being admitted. Every authenticated HTTP write whose CID is bound to a different source address is still refused (`409 Duplicate device identity`), so a clone cannot corrupt the causal vector-clock/tombstone authorship through the data plane. The slave surfaces a genuine `cid_conflict` reason as a clear `[SECURITY]` error. Every detection point emits the `duplicate_identity` UI event (`hsync_common.protocol.events.UiEventName`), surfaced as a Desktop notification. |

On the unauthenticated (no `P2P_KEY`) WSS `hello` path the declared CID is not
authenticated, so a hostile peer that observes mDNS could squat another
slave's CID and get the legit slave refused while it holds the connection.
No-key mode is read-only by default: rendezvous, WSS availability publication,
list/download/source lookup, and download-delta reads remain available, while
write-capable startup and every mutating HTTP route are denied unless the
explicit dangerous opt-in is set. CID squatting can therefore affect
availability/source hints but cannot authorize a filesystem mutation.
| Connection pinning | `ssl_utils.py` | `create_fingerprint_ssl_context`, `FingerprintHTTPAdapter`, `verify_peer_cert_fingerprint` (no TOCTOU) |
| Pinned session trust | `utils/http.py:get_http_session` | A fingerprint-pinned session sets `trust_env = False`: the pinned fingerprint is the whole trust anchor (TOFU), so `*_proxy`, `REQUESTS_CA_BUNDLE`/`CURL_CA_BUNDLE` and `.netrc` must not add a second one — an environment proxy would route the pinned peer connection through a third party. Also removes `requests`'s per-request environment-proxy resolution (5 calls/file, ~0.85 ms CPU/file on a burst). Remote-mode sessions keep the default (`trust_env = True`) |

HTTPS/WSS is mandatory in p2p mode (no plaintext fallback). Write-capable no-key
sync requires `--allow-unauthenticated-writes` or
`HSYNC_P2P_ALLOW_UNAUTHENTICATED_WRITES=true`; TTY state never authorizes it
(`main_logic._check_p2p_write_policy`). A keyless (no shared secret) run,
read-only included, additionally requires `--allow-unauthenticated-p2p`
(`HSYNC_P2P_ALLOW_UNAUTHENTICATED=true`) or an interactive confirmation
(`main_logic._check_p2p_keyless_policy`). A raw key present but shorter than the shared strength floor
(`validate_group_key`, 32 characters) exits 1, as does an
`HSYNC_P2P_PASSPHRASE` shorter than 12 characters
(`validate_group_passphrase`), before any network work: the key is the bucket
token's only entropy. An accepted passphrase logs one INFO line stating that the
group key was derived and that the *shared password* (not the derived key) is
what every device must use — a group mixing the two input forms derives
different keys and fails later with an authentication error.

The mDNS trust refusal is **not fatal** (nor is the rendezvous's: a refused
rendezvous source is disabled while rendezvous continues, ADR-0045): the
rendezvous loop retries continuously, so `_evaluate_master_pin` dedupes both the
log block and the structured event through `_mark_trust_notice` /
`_clear_trust_notice` (`p2p_handler.py`) over a `notified` map keyed
`(kind, cid)` → last fingerprint (created in `run_p2p_mode`, threaded through
`_run_as_slave`). The entry is cleared once the connection proceeds, so a later
flip re-notifies. TOFU logs
`trust_messages.known_peer_added_message`; a changed pin logs
`peer_mismatch_guidance` (`[FINGERPRINT CHANGED]`); an unconfirmed first sighting
(`ask` without a terminal, or `strict`) logs
`peer_pairing_needed_guidance` (`[PAIRING NEEDED]`); a changed seeder source logs
`peer_source_changed_line` in `p2p_sources.authorize` (per-session CID disabling
already dedupes that one).

> Human guide: `../../docs/p2p-mode.md`. Election/security rationale:
> ADRs 0001/0002 + `p2p-protocol.md` (see [decisions.md](../decisions.md)).

## Role handover on the single port (seeder ⇄ master)

The slave seeder and the master serve on the **same** listener
(`P2PServer`: one TLS port for HTTPS REST + WSS), so a role change hands it
over: `stop_serving()` retires the role (503 for any request while no role is
served, publish gate closed) and `P2PWebSocketServer.stop()` closes the live
control-plane clients. A pooled connection from the seeder era therefore cannot
be served by the retired role after promotion. See `decisions.md`
("retired server role") and the `TestRoleHandover` unit/BB guards.

## rdv rendezvous plan (`rdv_client.py`, `rdv_frames.py`, `stun.py` — C2)

Cross-network rendezvous uses a `rdv/1` rendezvous node (SSOT: `hsync-rendezvous`).
The wire contract is mirrored in `hsync_common.protocol.rendezvous` (frames +
strict validators); the client side is split so transport details stay out of
peer state:

| Symbol | Line | Role |
| ------ | ---- | ---- |
| `RendezvousClient` | `hsync_client/rdv_client.py::RendezvousClient` | synchronous `rdv/1` client: one QUIC/TLS 1.3 connection (ALPN `hsync-rdv/1`), one bidi stream per request, NDJSON frames; `register`/`refresh`/`leave`/`query`. ADR-0034 trust fields: `fingerprints` (pin, up to two) / `tofu` (trust on first use). The TLS/TCP connect + handshake is bounded by `RDV_TCP_CONNECT_TIMEOUT_S` (`hsync_client/rdv_client.py::RDV_TCP_CONNECT_TIMEOUT_S`), so a node that only answers on QUIC fails this path fast (a logged `unreachable`) instead of stalling the lease loop on the kernel's multi-minute connect timeout. The **reply** budget (`RDV_REPLY_TIMEOUT_S`) is separate and deliberately longer than a "healthy" RTT: a reply lost on a saturated uplink is retransmitted by the transport's own loss recovery (QUIC PTO ladder ~1+2+4+8 s), so a shorter wait abandoned rounds that would have succeeded — observed as `timed out waiting for an ack` on every upload that filled the uplink. It stays below the node's 30 s idle reaper, so a silent peer is still detected inside one connection lifetime; `RendezvousUnreachable.detail` carries the reason without the `host:port` prefix, so a caller that already names the authority does not print it twice |
| `build_register_frame` / `build_refresh_frame` / `build_leave_frame` / `build_query_frame` | `hsync_client/rdv_frames.py::build_register_frame`–`hsync_client/rdv_frames.py::build_query_frame` | TypedDict frame builders; every request is re-validated against the mirror before it is sent (fail-fast, no network on an invalid frame). `build_register_frame` always emits the election advertisement |
| `RendezvousError` / `RendezvousUnreachable` / `RendezvousProtocolError` / `RendezvousRefused` / `RendezvousFingerprintMismatch` | `hsync_client/rdv_client.py::RendezvousError`–`hsync_client/rdv_client.py::RendezvousFingerprintMismatch` | transport failure vs contract violation vs **uniform refusal** (`token_required`/`rate_limited`/`overloaded` answered to `register`/`refresh`; `overloaded` is node capacity, not client abuse) vs pin/TOFU mismatch (disables the rendezvous source; ADR-0045) |
| `observed_address` | `hsync_client/stun.py::observed_address` | server-reflexive public `ip:port` from a validated `ack` (STUN-echo) |

| `RdvRendezvous` | `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous` | the `RendezvousPlan` implementation (extends `RendezvousPlanState`): lease loop (register → refresh → query) at the `rdv/1` cadence `RENDEZVOUS_SERVER_REFRESH_INTERVAL` (default 30 s, spec `rdv-1.md`; env `HSYNC_RENDEZVOUS_SERVER_REFRESH_INTERVAL`, range 1–300), peer sample → `PeerManager`, plus an **event-based** `wait_for_rendezvous` (`PeerManager.wait_for_change`, no network) so the wait never polls `query` — the node's per-source query budget admits the client's cadence (§Auth of `protocol-spec/rdv-1.md`), and a refusal arms a `retry_after` backoff. `RdvRendezvous._query_interval` is what the cadence actually is: a start-up burst (`RENDEZVOUS_QUERY_BURST_INTERVAL` × `RENDEZVOUS_QUERY_BURST_COUNT`, restarted on a network change and ended by a refusal), then `RENDEZVOUS_QUERY_ACTIVE_INTERVAL` while no master is known — the fastest the budget allows — and the configured lease cadence once the group is provably complete — a serving peer relays its own `connected` count, so seeing fewer peers than `1 + max(connected)` means the random sample missed someone (`_group_looks_incomplete`), and a drawn peer whose `endpoints[]` are not published yet (its first `register` precedes the STUN echo) keeps the fast cadence plus a bounded burst of immediate re-samples (`_track_unpublished_peer`, `RENDEZVOUS_UNPUBLISHED_SAMPLE_RETRIES`). `request_sample` (`hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous.request_sample`) opens that gate out of band: the master calls it from the WebSocket admission callback (`hsync_client/p2p_handler.py::_run_as_master`), so a joining peer is listed within ~1 s instead of up to a full cadence — the admission proves the peer exists, but the shared peer state is fed by samples. Two peers behind one public IP share the node’s per-`(IP, bucket)` query budget, so a refusal can bound that latency in a same-NAT household. A **failed round** (`_record_lease_failure`) is a slow link until proven otherwise: the first `RDV_FAILURE_WARN_AFTER - 1` failures log at INFO only, the WARNING and the structured UI warning start from the Nth, the burst is cancelled (each attempt already cost the whole reply budget) and the wait doubles with jitter (`RDV_FAILURE_BACKOFF_BASE_S` .. `RDV_FAILURE_BACKOFF_MAX_S`), because peers behind one public IP share the node's query budget. A successful round (`_clear_lease_failure`) resets the streak and retracts the warning. A `RendezvousFingerprintMismatch` / `RendezvousNotTrusted` stops the lease loop (never retried, never contacted again) and disables **that source only** (`_disable_source`, `source_disabled()`, which also forgets the evidence it contributed): a structured warning (`reason="untrusted"`) is published and mDNS keeps the group discoverable, so the run continues (ADR-0045); an unreachable node keeps retrying with a transient warning (`reason="unreachable"`). Registration republishes the election advertisement on every role change (`_republish_advert`, `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous`) and `update_server_ready`/`update_server_not_ready` mirror the incumbency into the shared `PeerManager`; relayed peers map the advertisement verbatim (`_peer_from_wire`, `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous`) and keep the relayed `endpoints[]` candidates (at most four, the node's relay bound), promoting a same-subnet candidate to the peer's primary address so a same-NAT peer dials the local path (no NAT hairpin); a register is never sent without the local certificate fingerprint (the frame would carry an unusable pin) |
| `MultiRdvRendezvous` | `hsync_client/p2p_rendezvous_multi.py::MultiRdvRendezvous` | the fan-out over N discovery servers: one `RdvRendezvous` per endpoint (each keeps its own transport, trust policy, observed endpoint and published candidates) over **one** shared `PeerManager`, so `add_peer` merges the samples by CID and the election stays single. Readiness is *any usable source published* (a server that is down or refused must not delay the data plane); `source_disabled()` is true only when every source stopped for good. Relay wiring is composite too: `FailoverRelayDialer` tries the servers in order (the record does not say which node paired the peer) and `GroupRelayAcceptor` registers the listener on every server. `SharedUpnpMapping` (in `p2p_rendezvous_rdv.py`) keeps a single UPnP mapping for the whole process. |
| `candidate_endpoints` | `hsync_client/nat_traversal.py::candidate_endpoints` | ordered, de-duplicated dialable candidates for the `register` `endpoints[]`, both direct tiers represented: the `udp` server-reflexive endpoint (learned by `P2pUdpSocket.observe`), the `tcp` observed address, the UPnP-mapped `tcp` endpoint on the **default-route** interface, the `tcp` `listen_port` of that interface, then the `udp` one and the remaining interfaces for both protocols. A multi-homed node is thus dialable from any of its real networks; the UPnP external port is never paired with a non-primary interface; the list is capped at `MAX_ADVERTISED_ENDPOINTS` (4) because the rendezvous relays only the first four declared (rdv-1.md), and de-duplication keys on `(proto, host, port)` so a dial path is never lost |
| `P2pUdpSocket` / STUN client | `hsync_client/p2p_udp.py` / `hsync_client/stun.py::binding_request` / `hsync_client/stun.py::parse_xor_mapped_address` | the direct data plane's process-wide UDP socket (`P_udp`): bound lazily dual-stack (IPv4 fallback), one per process shared by every rendezvous source, opened before the first publication and re-probed after a network change (`reset_observation`). `observe` learns the socket's public endpoint with an RFC 5389 binding exchange to the node (bounded by `STUN_TIMEOUT_S` × `STUN_RETRIES`), verifying the echoed transaction id; a silent node leaves the tier unpublished instead of blocking. The socket stays bound for the punch that will dial from it |
| `UpnpMapper` / `discover_igd` | `hsync_client/upnp.py` / `hsync-common/hsync_common/upnp.py` | best-effort TCP port mapping for the master (opt-in, off by default); the SSDP/SOAP core (SSRF-hardened) is the shared `hsync_common.upnp` SSOT, the client adds only the lifecycle; every failure degrades to "no UPnP" (node stays slave-only). `UpnpMapper.verify` re-adds the mapping (`AddPortMapping` is idempotent) and falls back to rediscovery when the cached IGD no longer answers or a previous check dropped it — the mapper keeps the requested internal port, exposes the live one (`UpnpMapper.external_port`) and clears both on `unmap`, so a teardown is never resurrected — which repairs a router reboot in one step; `SharedUpnpMapping.verify` wraps it under the shared lock and reports the external port or `None` |
| `get_local_ip` / `get_local_addresses` | `hsync_client/net_utils.py::get_local_ip` / `hsync_client/net_utils.py::get_local_addresses` | shared local-address probe (mDNS advertiser, rendezvous candidates, p2p handler). `get_local_addresses` returns `LocalAddresses(ipv4, ipv6)` from `ifaddr.get_adapters()` (`_get_adapters` seam): every active non-loopback IPv4 (default-route first, LAN before global) and IPv6 (ULA/global; loopback/link-local/multicast/unspecified dropped), skipping loopback/tunnel/virtual adapters (`name`/`nice_name` markers on Windows, `docker*`/`br-*`/`veth*`/… elsewhere). Falls back to the hostname IPv4 list and never fails startup. `get_local_ip` is the IPv4 default-route UDP probe used for route detection |
| `normalize_peer_ip` / `address_family` | `hsync_client/net_utils.py::normalize_peer_ip` / `hsync_client/net_utils.py::address_family` | map an IPv4-mapped source (`::ffff:a.b.c.d`) back to IPv4 at the request ingress (peer records, leave/ownership, duplicate identity) and classify an address literal's family (4 for a non-literal) |
| `same_subnet` | `hsync_client/net_utils.py::same_subnet` | LAN-adjacency test (IPv4 `/24`, IPv6 `/64`) shared by the peer-source ranking and `dial_candidates` |
| `dial_candidates` / `CandidateEndpoint` | `hsync_client/p2p_peers.py::dial_candidates` / `hsync_client/nat_traversal.py::CandidateEndpoint` | order a peer's dial candidates host/LAN-first (loopback + any-local-interface same-subnet before the advertised ones), degrading to a synthesized `tcp` candidate for the primary endpoint when no candidate list is known. Candidates are the typed `(proto, host, port)` records of the model, so a dial path is never confused across protocols; `Peer.endpoints` / `PeerSnapshot.endpoints` are `tuple[CandidateEndpoint, ...]` and the per-source union de-duplicates on `(proto, host, port)` (`hsync_client/p2p_peer_models.py::_endpoints_union`) |
| `_probe_master_endpoint` / `_select_master_endpoint` | `hsync_client/p2p_master_connect.py::_probe_master_endpoint` / `hsync_client/p2p_master_connect.py::_select_master_endpoint` | pick the first reachable candidate by a fingerprint-pinned TLS handshake with a bounded per-candidate timeout (`MASTER_CANDIDATE_PROBE_TIMEOUT_S`, 3 s); single-candidate peers skip the probe |

Readiness & banner: `run_p2p_mode` logs the active plan at startup
(`Discovery: mDNS on the local network` vs `Discovery: mDNS on the local network
+ rendezvous HOST:PORT (cross-network; UPnP on|off)`). The **rendezvous plan only**
adds a readiness gate: the master emits `[READY]` (and writes the ready file)
only after `endpoint_published()` — i.e. after the second `register` that carries
the `endpoints[]` — and never waits on a source that is already disabled. The
mDNS plan returns `True` immediately, so its readiness
timing is unchanged. The wait is bounded by `READINESS_ENDPOINT_TIMEOUT_S`
(10 s) so a wedged lease loop degrades to an ungated start instead of hanging.

The same startup also emits the **`rendezvous` UI event** (`UiEventName.rendezvous`,
in `hsync-common/protocol/events.py`) with `plan` (`mdns` when no rendezvous,
`mdns+rendezvous` when one is configured) and, with a rendezvous, its host — so a
front-end can surface the active source(s) instead of silently degrading. The
desktop maps it to the `rendezvous_changed` signal; the payload stays a flat
optional-field object (no events-schema bump).

Lease semantics: the **first** `register` has no endpoint (public address not
known yet) and capacity 0; the `ack` carries the observed endpoint (STUN-echo);
once the handler signals `update_endpoint_ready(True)` the adapter maps the TCP
port (UPnP, if enabled) and sends a **second `register`** publishing
`endpoints[]` + the advisory `capacity` (0 unless peer-download is on). A
`refresh` renews TTL + `connected` only; if the node drops the lease, the loop
falls back to a full `register`. Relayed peers are fed to `PeerManager` only
when `reachable` is true and `proto == "tcp"`; the local CID is never re-added.

UPnP is best-effort and must stay observable. A failed mapping (no IGD, a
refused `AddPortMapping`) publishes a structured warning (`source="upnp"`,
`reason="unavailable"`, `RdvRendezvous._warn_upnp_unavailable`) and clears it
once a mapping exists (`emit_warning_cleared`); the node keeps the LAN
candidate and stays slave-only. While a master advertises an external endpoint
the lease loop re-checks the mapping every `UPNP_VERIFY_INTERVAL_S`
(`RdvRendezvous._verify_upnp_mapping`): a router reboot drops every mapping, so
the re-check re-adds it (`SharedUpnpMapping.verify`), clears the warning on
success, and on failure republishes the record without the dead external
candidate (the LAN candidates stay advertised) and warns again. Keeping the
record published is what keeps `_upnp_recheck_due` armed, so the next interval
re-maps from scratch and a reboot heals without a restart. The re-check is armed
from the publication, not from process start, so a failed mapping is not
re-probed on every lease tick: each probe is a blocking SSDP/SOAP exchange
bounded by the timeouts owned by `hsync-common/hsync_common/upnp.py::discover_igd`
and the SOAP helpers, and it replaces at most one `refresh` of that interval
(the re-check branch precedes the refresh branch, and the intervals are far
apart), so the lease stays valid throughout.

Election advertisement: every `register` carries the local
`server_ready`/`prefer_master`/`never_master`/`sync_direction` (decision #31 in
`hsync-rendezvous`), the node echoes them verbatim on every
`query` peer, and `_peer_from_wire` maps **those** values into the shared
election — fabricating those values (`server_ready=True`,
`never_master=False` for every reachable peer) makes a read-only seeder look
like a serving master, which demotes a `--prefer-master` node, makes a
`--never-master` seeder electable and flaps the roles. Roles reach the rendezvous
two ways: `update_server_ready`/`update_server_not_ready` mirror the incumbency
into the shared `PeerManager` (`set_local_server_ready`, exactly like
`MdnsRendezvous._refresh_service`, otherwise a freshly relayed peer demotes the
local master) *and* bump an advertisement generation; the lease loop notices the
unsent generation and re-`register`s (`_republish_advert`) until the node
acknowledged the new value, so a promotion/yield is visible immediately and a
failed re-register retries instead of stranding a stale role. `refresh` never
carries or mutates the advertisement (a change requires a new `register`, like
`capacity`/`endpoints`). A **uniform refusal** (`{error: "token_required"|
"rate_limited"|"overloaded"}` in a `response`) is a legitimate `rdv/1` answer to
`register`/`refresh`: `RendezvousClient` raises `RendezvousRefused` for it (a
`response` without a valid `error` stays a `RendezvousProtocolError`), and the
lease loop keeps its state instead of resetting to a full register — the first
refusal per error is logged at WARNING, repeats at DEBUG. A `token_required`
refusal is the one the user can act on, so it also emits a structured warning
(one actionable line for the desktop toast: the node's `bucket=<key>` must hold
the group key derived from the shared password, `hsync derive-group-key`) plus a
multi-line recovery block in the log
(`hsync_client/p2p_rendezvous_rdv.py::_token_required_guidance`); `rate_limited`
and `overloaded` stay log-only.

Retraction is a wire action. `register` replaces the whole record
(`hsync_rendezvous.routing.PeerRecord.from_register`), so when the unified
listener stops serving — the seeder role ends, or the mastership is yielded — the
lease loop sends one frame without `endpoints[]` and with `capacity` 0
(`hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._retract_endpoint`; the loop
compares `RdvRendezvous._advertises_endpoints` with the published state, and a
role change goes through `RdvRendezvous._republish_advert`, which makes the same
choice). The relayed `reachable` flag turns false immediately instead of at the
record TTL, the `inbound` advertisement is cleared, and the UPnP mapping that
pointed at the port nothing serves any more is dropped; a failed round is retried
on the next wake. A node with neither readiness flag is not dialable, so its lease
expires while it keeps querying the node for peers.

`leave` has **no response frame** (spec): the client writes it and closes the
stream without waiting for a reply.

Candidate protos are not interchangeable. `_peer_from_wire` keeps **every**
relayed candidate on the peer, so a peer that advertises only a `udp` one is
still fed into the shared state (the direct tier's punch target, its udp endpoint
becoming the display primary because there is no tcp address), while the
connect probe (`hsync_client/p2p_master_connect.py::_select_master_endpoint`)
probes **only** `tcp` candidates — a TCP connect to a udp port could never
succeed — and the direct tier dials only the `udp` ones
(`hsync_client/p2p_master_connect.py::_direct_master_endpoint`).

**Shutdown is never allowed to fail.** Two guards keep a stop clean
(`hsync_client/asyncio_utils.py`):

- `run_on_fresh_loop` drives a synchronous exchange on a private loop; when the
  client's own loop is already running (a stop signal interrupted it) it closes
  the coroutine and raises the typed error instead of leaking it as "never
  awaited" and crashing with an unhandled `RuntimeError`. `RendezvousClient`
  translates that into a `RendezvousError`.
- `is_event_loop_teardown_error` recognises asyncio's loop-state `RuntimeError`
  messages ("This event loop is already running", "Cannot close a running event
  loop", "asyncio.run() cannot be called from a running event loop"):
  `run_p2p_mode` and `run_sync` treat them as the tail of an interrupted stop, so
  the process exits **0** instead of reporting a crash.

`RendezvousPlan.stop()` sends its best-effort `leave` under a catch-all: a
departure frame is a courtesy, and nothing it does may replace a clean stop with
a traceback (this is what made "Cancel" on a desktop preview show a PyInstaller
failure). A black-box integration test
(`tests/test_bb_p2p_rendezvous_client.py`, gated by `HSYNC_BB_P2P=1`, skipped when
the sibling rendezvous is not built) spawns the real `hsync-rendezvous` on loopback
and drives register → ack/STUN-echo → query relay → refresh → leave over the
public wire.

TLS trust (ADR-0034/0035): the rendezvous is authenticated **before any frame is
written** — after the QUIC handshake the client reads the peer certificate
(aioquic's private `tls._peer_certificate`, isolated in `_peer_certificate`
`rdv_client.py`) and checks it against the accepted set: a terminal-confirmed
`ask` prompt (the default policy), explicit `--rendezvous-server-fingerprint` pins (up to
two for a rotation window) or the opt-in `--rendezvous-server-tofu` store
(`rendezvous_trust.py`, a `{host:port} → current` map under
`HSYNC_RENDEZVOUS_SERVER_TRUST_FILE`). A first pin (prompt accepted or TOFU) logs the
SSH-style `Permanently added 'host:port' (SHA256) to the list of known hosts
(<path>)` (`trust_messages.known_hosts_added_message`) so the operator learns
where the pin lives. A refusal raises `RendezvousFingerprintMismatch`, whose `str`
is the concise case-specific reason (changed pin, node not pinned under `strict`,
no match against `--rendezvous-server-fingerprint`) and whose `guidance` carries the
SSH-style recovery block — presented fingerprint, store path and the exact
`hsync trust rendezvous-server add|remove` commands — logged once by `_lease_loop`
(`p2p_rendezvous_rdv.py`), which then disables the rendezvous source; the
structured warning repeats only the concise reason. The same refusal emits a
structured event: a strict-unknown node emits `pairing_needed`
(`scope="rendezvous"`), a changed pin / explicit-pin mismatch emits
`fingerprint_changed`. The connection closes with
zero bytes sent; the lease loop stops instead of retrying, the node is never
contacted again, and the mDNS source keeps the run alive.
`--insecure` disables verification (tests/loopback only, mutually exclusive with
pin/TOFU); `--ca-cert` is **refused** in `hsync p2p` (it is a server-mode knob,
and a self-signed rendezvous has no usable CA/hostname). With no pin/TOFU the
client keeps `verify_mode=CERT_REQUIRED` (fail-closed against a self-signed
node). `DEFAULT_QUIC_IDLE_TIMEOUT = 30.0`. Config surface: `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` (an ordered, comma-separated
list of `HOST[:PORT]` endpoints: `host`, `host:port`, `[IPv6]`, `[IPv6]:port` via
`hsync_common.endpoint.parse_endpoint_list` + the channel default port; no
scheme/path), `HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS` (`ENDPOINT=FP[|FP]` entries
parsed by `hsync_common.protocol.pairing.parse_pin_map`, bound to the configured
endpoints by `hsync_client/config.py::resolve_rendezvous_server_pins`, then handed to each
child as `CONFIG["RENDEZVOUS_SERVER_PINS"]` so every server keeps its own
identity), `HSYNC_RENDEZVOUS_SERVER_TOFU`, `HSYNC_MAP_DATA_PORT`,
`HSYNC_P2P_LISTEN_PORT` (`constants.RENDEZVOUS_DEFAULT_PORT = 443`).

Token authentication: a **protected bucket** or a **private node** gates
`register`/`refresh`/`query` (and `leave` in private mode) on a `bucket_token`
the client derives from the **p2p group key** — `derive_bucket_token(P2P_KEY,
REMOTE_BUCKET)` (SSOT `hsync_common.protocol.rendezvous`), fed from
`config["P2P_KEY"]` (`main_logic.py`; a `HSYNC_P2P_PASSPHRASE` is derived to the
key first, a raw `HSYNC_P2P_KEY` is used as-is; hidden `--p2p-passphrase-fd` /
`--p2p-key-fd` pipes for a parent) into `hsync_client/p2p_rendezvous.py::build_rendezvous_plan` → `RdvRendezvous`
(`hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous`), so a token exists only when a key is set. The
same key is the p2p data-plane credential (`Authorization: Bearer`): one key per
client, which authenticates to any protected bucket whose group key equals it.
Refusals stay uniform (`token_required` → `rate_limited`), so the client cannot
detect which buckets exist.
