# Serve HTTP/2 and HTTP/3 with Caddy

Caddy accepts HTTP/1.1 and HTTP/2 on TCP 443 and HTTP/3 on UDP 443. It terminates TLS and forwards requests to the HSYNC hub on loopback. The same hostname serves REST transfers and the client's WebSocket event channel.

## Deploy the listener

Point the DNS record for `hub.example.org` at the server. Allow incoming TCP 443 and UDP 443 through the host firewall, NAT and any load balancer. Allow TCP 80 if Caddy will serve HTTP redirects or use the HTTP ACME challenge. If you publish an IPv6 address, make the same ports reachable over IPv6.

Run the hub bound to loopback. Its default listener uses cleartext HTTP on port 9753.

```sh
hsync-server --host 127.0.0.1 --port 9753
```

Keep the hub's existing account, bucket and state configuration. To retain the client IP for server-side rate limiting and logs, set `HSYNC_TRUSTED_PROXIES=127.0.0.1` in the hub's environment.

Put the following site in the Caddyfile, replacing the example hostname. Caddy obtains and renews the public certificate for this site. The access log records the protocol that each client used.

```caddyfile
hub.example.org {
    log
    reverse_proxy 127.0.0.1:9753
}
```

Validate the configuration and reload the Caddy service.

```sh
caddy validate --config /etc/caddy/Caddyfile
sudo systemctl reload caddy
```

On a private network, use a certificate issued by your own CA and configure Caddy's `tls /path/to/fullchain.pem /path/to/private-key.pem` directive inside the site. Give the client the issuing CA certificate with `--ca-cert`. Use an HTTPS upstream with a trusted certificate if Caddy and the hub run on different machines.

## Sync and verify the protocol

Set `HSYNC_API_KEY` to the account token. Choose a transport when starting the client. Omitting the protocol flag selects HTTP/1.1.

```sh
hsync server --http2 --server-url https://hub.example.org:443 -b photos -p ./photos
hsync server --http3 --server-url https://hub.example.org:443 -b photos -p ./photos
```

The public URL must include the external port when it differs from the hub's default. HTTP/3 uses UDP for REST transfers. Keep TCP available for TLS identity checks and the WebSocket event channel. A firewall that drops UDP can leave a TCP connectivity check green while HTTP/3 fails.

Check the Caddy access log for a file upload or download. The `request.proto` field records `HTTP/2.0` or `HTTP/3.0`. A WebSocket connection can appear as `HTTP/1.1`. With a systemd installation, read the Caddy service journal with `journalctl -u caddy -f`.

## Reproduce the integration check

Install Caddy 2.11.9 and check out `hsync-common` and `hsync-server` alongside the client. The [CI workflow](../.github/workflows/ci.yml) pins the sibling commits and checks the Caddy release checksum.

```sh
poetry install --with blackbox
HSYNC_BB_HUB_PROTOCOLS=1 poetry run pytest -q tests/test_bb_hub_protocols.py
```

Set `HSYNC_TEST_CADDY` to an executable path if Caddy is outside `PATH`. The suite runs the client, Caddy and the hub on loopback with a temporary TLS identity. For each transport it synchronizes 16 files of at least 4 MiB, checks the negotiated protocol and SHA-256, and exercises a partial upload across a hub restart, a Range download and recovery when the hub commits an upload and the client receives a 503.

See [Caddy's protocol settings](https://caddyserver.com/docs/caddyfile/options#protocols) and [reverse proxy configuration](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy).
