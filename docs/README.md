# HSYNC Client — Documentation

HSYNC is a file-synchronization client. It keeps a local directory in sync in
real-time either with a central **HSYNC server** (Server Mode) or directly with
other devices (peer-to-peer **p2p Mode**) — on the same local network via mDNS,
or across networks through an optional rendezvous. It ships as a
single self-contained binary — no Python runtime is required to run it.

## Start here

This guide is organised as a linear journey; pick the step that matches where
you are.

### 1. Install

Pick a method in the [Getting Started](getting-started.md) chooser (installer
script, standalone binary, `.deb`, WD My Cloud OS5, or from source); the asset
names and checksums are in [Installation](installation.md).

- [`.deb` package guide](debian-package.md) — systemd service, custom paths, ACLs.
- [Migration Guide](migration.md) — coming from rsync, Syncthing, or manual copies.

### 2. Choose a mode and run your first sync

HSYNC runs in two mutually exclusive modes. The [Getting Started](getting-started.md)
chooser picks the right path; each path is a complete, copy-paste walkthrough:

| Mode | Walkthrough | Best for |
|------|-------------|----------|
| **Server Mode** (central server) | [Getting Started — Server Mode](getting-started-server.md) | remote / internet sync, multiple sites |
| **p2p Mode** (peer-to-peer) | [Getting Started — p2p Mode](getting-started-p2p.md) | devices on the same network (mDNS) or across networks via a rendezvous; no server |

For the concepts behind each mode (how they work, security, master election),
see [Server Mode](server-mode.md) and [p2p Mode](p2p-mode.md).

### 3. Configure

- [Configuration](configuration.md) — shared options: sync, compression, delta, logging, auto-tuning.
- [Configuration — Server Mode](configuration-server.md) — server URL, API key, SSL/TLS, env vars.
- [Serve HTTP/2 and HTTP/3 with Caddy](caddy-hub.md) - public listener, certificates and protocol checks.
- [Configuration — p2p Mode](configuration-p2p.md) — rendezvous, master election, `HSYNC_P2P_PASSPHRASE`/`HSYNC_P2P_KEY`, stability.
- [Sync Modes](sync-modes.md) — server vs p2p topologies and how to combine flags.

### 4. Choose the p2p rendezvous scope

mDNS rendezvous on the local network is **always on**; a rendezvous only adds
cross-network rendezvous on top of it.

| Task | Guide |
|------|-------|
| Sync devices on the **same network** (mDNS only, no rendezvous) | [Sync on the local network](p2p-lan.md) |
| Sync across networks through a **rendezvous** (mDNS stays on) | [Sync across networks](p2p-rendezvous.md) |

### 5. Operate

| Task | Guide |
|------|-------|
| Practical recipes (backup, mirror, multi-device, bandwidth) | [Examples](examples.md) → `examples-server.md` / `examples-p2p.md` |
| Schedule one-shot syncs (cron, systemd, launchd, Task Scheduler, alerts) | [Scheduling](scheduling.md) |
| Read the client logs | [Log Labels](log-labels.md) |
| Restore a deleted file | [Trash](trash.md) |
| Troubleshooting | [Troubleshooting](troubleshooting.md) — [FAQ](faq.md) (common + `faq-server.md` / `faq-p2p.md`) |

### 6. Understand

- [Authentication](authentication.md) — API key, P2P_KEY, hello handshake.
- [Sync Flow](sync-flow.md) — client-side flow, split by mode.
- [Conflict Resolution](conflict-resolution.md) — causal model and decision trees.

### 7. Reference & internals

- [Usage](usage.md) — CLI syntax and behaviour (symlinks, error handling, auto-tuning).
- [Performance](performance.md) — measured throughput by mode, workload and phase.
- [Platform limits](platform-limitations.md) — what Linux, Windows and macOS each guarantee (permissions, symlinks, long paths, case-insensitive names).
- [Internal architecture](internal/architecture.md) — how the client is structured.
- [p2p protocol internals](internal/p2p-internals.md) — deep P2P details.
- [Auto-tuning internals](internal/autotune.md) — environment-adaptive defaults.
- [Developer Guide](internal/developer.md) — for contributors.
- [Test Suite Guide](internal/testing.md) — test structure, fixtures, cross-project testing.
- [Hub transfer recovery and HTTP/2 / HTTP/3 measurements](internal/hub-transport-evaluation.md) — interrupted transfers, receive windows and concurrent downloads.
- [HTTP/1.1 upload measurements](internal/http1-upload-measurements.md) — SQLite durability, multipart writes and directory scan timings.
- [Stress Test Plan](internal/stress-test-plan.md) — load/replication stress harness for p2p and server mode (design + resume checklist).
- [Relay Rendezvous Plan](internal/relay-rendezvous-plan.md) — public third-party rendezvous services as a rendezvous alternative: feasibility study, go/no-go gates and the measurement-harness spec (plan only, not implemented).

## Associated Ecosystem Components

> The other HSYNC ecosystem components are listed in the
> [project README](../README.md#associated-ecosystem-components).
