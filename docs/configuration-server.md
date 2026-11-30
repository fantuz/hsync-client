# Configuration — Server Mode

Server-mode configuration for connecting to a central HSYNC Server.

> For shared options (sync, compression, delta, logging), see [Configuration](configuration.md).
> For p2p options, see [Configuration — p2p Mode](configuration-p2p.md).

## Server Connection Options

| Option | Description | Default |
|---|---|---|
| `--server-url` | Sync-server URL: a full `https://…[/path]` URL or a bare `HOST[:PORT]` (HTTPS implied, default port `9753`); required in server mode unless `HSYNC_SERVER_URL` is set | `HSYNC_SERVER_URL` |
| `-b, --bucket` | Bucket name | (required; CLI only) |
| `--ca-cert` | Path to CA certificate for self-signed server certs | — |
| `--server-trust` | TLS trust policy: `auto`, `chain` (default), `ask`, `accept-new`, `strict`, `none` | `chain` |
| `--server-fingerprint` | Pin the server certificate fingerprint (`sha256:<hex>` or bare hex; repeat up to two for a rotation window) | — |
| `--server-tofu` | Trust the server certificate on first use (TOFU) | `false` |
| `--upload-journal` | Remember pending content uploads in the local folder's state database and check the hub before resending after a restart | `false` |
| `--insecure` | Skip SSL certificate verification | `false` |
| `--http2` | Offer HTTP/2 on HTTPS hub REST connections | `false` |
| `--http3` | Require HTTP/3 over QUIC for hub REST requests | `false` |

There is **no** `--api-key` flag. The account token is read from the
`HSYNC_API_KEY` environment variable. The desktop GUI (and other parent
processes) may pass it on a pipe with the hidden `--api-key-fd` flag; that
option is not part of the interactive CLI. The fd form is POSIX-oriented; on
Windows set `HSYNC_API_KEY` or load an `--env-file` instead.

Enable the journal on each run that should participate in recovery. A full sync
records groups of up to 16 planned uploads before sending them. A watcher records
a single upload immediately. After an interruption, the normal sync plan still
decides which files can be sent. For an uncertain upload the client rechecks
the source SHA-256 and asks the same hub and bucket for the current offset.
A complete file needs no second body. When the hub cannot confirm its status,
the entry stays pending. The journal tracks content. Permissions and timestamps
converge through the ordinary metadata sync.

## HTTP/2 for hub transfers

Use `hsync server --http2 --server-url https://hub.example.org -b photos` to
offer HTTP/2 for REST requests to the hub. Concurrent transfer workers share
a TLS connection when the hub or its reverse proxy negotiates H2. An HTTPS
endpoint that selects HTTP/1.1 still works. The default is HTTP/1.1.
For an HTTP/2-only reverse proxy, include its listening port in the URL
(for example, `https://hub.example.org:443`) to skip automatic port detection.

The option supports the usual CA, custom CA and pinned server certificates.
Connections using a forward proxy, a client certificate, or `--insecure` use
the existing HTTP/1.1 transport. The WebSocket event channel and P2P transfers
use their existing transports.

## HTTP/3 for hub transfers

Run `hsync server --http3 --server-url https://hub.example.org:443 -b photos`
against an HTTP/3 listener. Set the UDP listening port explicitly for
nonstandard ports. The client opens QUIC directly and requires the server
to negotiate HTTP/3. A blocked UDP port or failed handshake reports a
connection error. HTTP/1.1 remains the default when both flags are omitted.

HTTP/3 supports the normal CA store, `--ca-cert`, certificate pinning and
explicit `--insecure`. The adapter checks a configured pin on the QUIC
connection before sending the authorization header. Use a direct connection
for HTTP/3. Forward proxies and client certificates are rejected. Continuous
sync also needs TCP for WebSocket events on the same public endpoint.
See the [Caddy deployment guide](caddy-hub.md).

If a hub upload loses its reply, the client checks the stored content or
partial offset before resending during the same retry sequence. Downloads
verify the complete SHA-256 before replacing the destination. See the
[recovery tests and protocol measurements](internal/hub-transport-evaluation.md).

## Server certificate trust

By default the client validates the server certificate with the standard CA
chain (`chain`); a reverse proxy with a public-CA certificate works with no extra
configuration. For a self-signed server (the `hsync-server` built-in TLS, common
on a LAN) choose one of the SSH-style policies:

| Policy | Behaviour |
|---|---|
| `auto` | Stored pin, else standard CA validation when valid, else pin the first sighting (Desktop default) |
| `chain` | Standard CA validation; no fingerprint pinning (default) |
| `ask` | Show the fingerprint and ask on first contact; fail closed without a terminal |
| `accept-new` | Pin the first sighting silently (Trust-On-First-Use) |
| `strict` | Require an out-of-band pin; refuse an unknown or changed certificate |
| `none` | No verification (`--insecure`; loopback/tests only) |

A changed fingerprint is always refused as a possible man-in-the-middle. Pins
live in the known-hosts store and are managed like the rendezvous store:

```bash
hsync trust server fingerprint server.example.com
hsync trust server add server.example.com sha256:FINGERPRINT
hsync trust server list
hsync trust server remove server.example.com
```

`sudo hsync-server admin tls fingerprint` on the server host prints its own
fingerprint for the out-of-band step.

## Environment Variables — Server Mode

| Variable | Description | Default |
|---|---|---|
| `HSYNC_SERVER_URL` | Sync-server URL: bare `host`, `host:port`, `[IPv6]`, `[IPv6]:port`, or a full `https://…[/path]` URL (same as `--server-url`) | (required or pass `--server-url`) |
| `HSYNC_API_KEY` | Account token (`hs_<id>_<secret>`) | (required in server mode) |
| `HSYNC_SERVER_TRUST` | TLS trust policy (`auto`/`chain`/`ask`/`accept-new`/`strict`/`none`) | `chain` |
| `HSYNC_SERVER_FINGERPRINT` | Certificate fingerprint(s) to pin (up to two) | — |
| `HSYNC_SERVER_TOFU` | Trust the certificate on first use | `false` |
| `HSYNC_SERVER_TRUST_FILE` | File storing the trusted server fingerprints | `$HSYNC_STATE_DIR/server_known_hosts.json`; the XDG/local-state path when the state dir is unset |
| `HSYNC_DELTA_MIN_FILE_SIZE` | Min file size for delta transfer in server mode | `262144` (256 KB) |

Bucket, local path, sync mode (`--once`), and sync direction are **CLI flags**, not
environment variables. Putting `HSYNC_BUCKET` in an env file has no effect.

## Environment files

The client does **not** load `./.env` by itself. Pass a file explicitly:

```bash
export HSYNC_API_KEY="hs_ACCOUNT_ID_ACCOUNT_SECRET"
hsync server --env-file ./hsync.env -b documents -p "$HOME/Documents"
```

With no `--server-url` on the command line the client reads the server URL from
`HSYNC_SERVER_URL` (set it in the env file, or `export` it in the shell). If
neither is provided, the client exits immediately with a usage error rather
than starting a connection attempt.

`--env-file` only applies `HSYNC_*` keys recognised by the client settings
model (for server mode: `HSYNC_SERVER_URL`, `HSYNC_API_KEY`, plus the shared
keys in [Configuration](configuration.md)). Alternatively, `export` the
variables in the shell (or `source` a file) before running `hsync`.

## See also

- [Configuration](configuration.md) — shared options (sync, compression, delta, ignore, logging)
- [Server Mode Guide](server-mode.md) — detailed walkthrough
- [Authentication — Client-Side](authentication.md) — auth flow diagrams
