# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Configuration management for HSYNC Client.

This module uses pydantic-settings for type-safe environment variable handling
and provides typed configuration structures for the application.
"""

from collections.abc import Mapping
from functools import lru_cache
from typing import Any, Literal, NotRequired, TypedDict, cast

from hsync_common import defaults as hsync_defaults
from hsync_common.constants import (
    DELTA_MIN_FILE_SIZE,
    DELTA_MIN_FILE_SIZE_P2P,
    RDV_DEFAULT_PORT,
    RDV_TRANSPORT_DEFAULT,
    RDV_TRANSPORTS,
)
from hsync_common.disk import BYTES_PER_MB
from hsync_common.endpoint import (
    HostPort,
    normalize_endpoint_list,
    normalize_server_url,
    parse_endpoint_list,
    parse_host_port,
    parse_port_list,
)
from hsync_common.env import load_env_file as _load_env_file
from hsync_common.models.tombstone import TOMBSTONE_TTL_DAYS_DEFAULT
from hsync_common.protocol.pairing import (
    UNSCOPED_PIN_KEY,
    FingerprintPins,
    endpoint_pin_key,
    parse_fingerprint,
    parse_pin_map,
)
from hsync_common.protocol.tls_trust import TrustPolicy
from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from hsync_client.constants import (
    HEARTBEAT_INTERVAL,
    HEARTBEAT_INTERVAL_MAX,
    HEARTBEAT_INTERVAL_MIN,
    MASS_DELETE_GUARD_DEFAULT,
    MASS_DELETE_PERCENT_DEFAULT,
    MASS_DELETE_THRESHOLD_DEFAULT,
    P2P_FETCH_FROM_PEERS_DEFAULT,
    P2P_PEER_READ_CAP_DEFAULT,
    P2P_PEER_READ_CAP_MAX,
    P2P_PEER_READ_CAP_MIN,
    P2P_PEER_SOURCES_MAX_DEFAULT,
    P2P_PEER_SOURCES_MAX_MAX,
    P2P_PEER_SOURCES_MAX_MIN,
    P2P_PUBLISH_INVENTORY_DEFAULT,
    P2P_SERVE_BLOCKS_DEFAULT,
    PEER_TIMEOUT,
    PEER_TIMEOUT_MAX,
    PEER_TIMEOUT_MIN,
    RENDEZVOUS_REFRESH_INTERVAL_MAX,
    RENDEZVOUS_REFRESH_INTERVAL_MIN,
    SERVER_DEFAULT_PORT,
)

# =============================================================================
# Environment File Loading
# =============================================================================


def load_env_file(file_path: str) -> None:
    """Load env vars from a file and clear the client settings cache.

    Thin wrapper around :func:`hsync_common.env.load_env_file` that binds
    the local cache invalidation callback.
    """
    _load_env_file(file_path, on_loaded=get_env_settings.cache_clear)


# =============================================================================
# Pydantic Settings for Environment Variables
# =============================================================================


def _normalize_fingerprint_list(value: object, subject: str) -> str | None:
    """Normalize a comma-separated pin list (up to two) and reject invalid entries.

    Shared by the rendezvous-server and server ``*_FINGERPRINTS`` fields: at most two
    fingerprints are accepted (a rotation window); each must be a valid
    ``sha256:<hex>`` / bare-hex digest. Fail-fast keeps an operator from silently
    pinning nothing.
    """
    if value is None:
        return None
    parts = [p.strip() for p in str(value).split(",") if p.strip()]
    if not parts:
        return None
    if len(parts) > 2:
        raise ValueError(f"at most two {subject} fingerprints are allowed (rotation window)")
    for part in parts:
        if parse_fingerprint(part) is None:
            raise ValueError(f"invalid {subject} fingerprint: {part!r}")
    return ",".join(parts)


class EnvSettings(BaseSettings):
    """
    Environment-based settings using pydantic-settings.

    All settings are loaded from environment variables with HSYNC_ prefix.
    """

    model_config = SettingsConfigDict(
        env_prefix="HSYNC_",
        env_file_encoding="utf-8",
    )

    # Server Connection
    server_url: str | None = Field(default=None, description="Sync-server URL")

    @field_validator("server_url", mode="before")
    @classmethod
    def _validate_server_url(cls, v: str | None) -> str | None:
        return normalize_server_url(
            str(v) if v is not None else None, default_port=SERVER_DEFAULT_PORT
        )

    @field_validator("rendezvous_server_endpoints", mode="before")
    @classmethod
    def _validate_rendezvous_server_endpoints(cls, v: str | None) -> str | None:
        """Accept an ordered list of ``HOST[:PORT]`` endpoints: no scheme, no path.

        The rendezvous channel is QUIC/UDP (not HTTPS), so the ``https://``
        validator used for ``HSYNC_SERVER_URL`` does not apply; normalization is
        the shared ``hsync_common.endpoint.normalize_endpoint_list`` (the same
        rule the desktop GUI applies to its rendezvous-server field).
        """
        if v is None:
            return None
        return normalize_endpoint_list(str(v), strict=True)

    @field_validator("rendezvous_server_fingerprints", mode="before")
    @classmethod
    def _validate_rendezvous_server_fingerprints(cls, v: object) -> str | None:
        """Validate the per-endpoint pin map (``ENDPOINT=FP[|FP][,…]``, ADR-0034).

        Syntax only: which endpoints exist, and whether the single-endpoint
        shorthand is allowed, is decided against the configured endpoint list
        (``get_rendezvous_server_pins``). Failing fast here keeps a typo from
        silently pinning nothing.
        """
        if v is None:
            return None
        raw = str(v).strip()
        if not raw:
            return None
        parse_pin_map(raw, strict=True)
        return raw

    @field_validator("server_fingerprints", mode="before")
    @classmethod
    def _validate_server_fingerprints(cls, v: object) -> str | None:
        """Normalize the server comma-separated pin list (see ADR-0036)."""
        return _normalize_fingerprint_list(v, "server")

    api_key: SecretStr = Field(default=SecretStr(""), description="API key for authentication")

    # Sync Settings
    stability_delay: int | None = Field(default=None, description="File stability delay in seconds")
    resync: int | None = Field(
        default=None,
        ge=0,
        description="Periodic resync interval in seconds (0 = disabled, unset = default)",
    )

    # P2P Mode Settings
    p2p_key: SecretStr | None = Field(default=None, description="P2P shared secret key")
    p2p_passphrase: SecretStr | None = Field(
        default=None,
        description=(
            "P2P shared password (at least 12 characters); derived to the group key "
            "with scrypt. Mutually exclusive with HSYNC_P2P_KEY."
        ),
    )
    p2p_group: str | None = Field(default=None, description="P2P group name for peer filtering")
    p2p_listen_port: int | None = Field(
        default=None, ge=1, le=65535, description="P2P master TCP listen port"
    )
    rendezvous_server_endpoints: str | None = Field(
        default=None,
        description=(
            "Ordered comma-separated list of rendezvous-server endpoints "
            "(HOST[:PORT], QUIC/UDP, no scheme), e.g. "
            "'rdv-a.example.net,rdv-b.example.net:8443'. The client leases and "
            "queries every reachable entry. Unset = mDNS-only discovery"
        ),
    )
    rendezvous_server_extra_ports: str | None = Field(
        default=None,
        description=(
            "Comma-separated extra UDP ports to try on EACH rendezvous-server "
            "endpoint (dial fallback; e.g. '53' to also try DNS when UDP 443 is "
            "blocked by the client egress firewall). Tried after the endpoint's "
            "own/default port"
        ),
    )
    rendezvous_server_fingerprints: str | None = Field(
        default=None,
        description=(
            "Rendezvous-server certificate fingerprint(s) to pin (comma-separated, "
            "up to two for a rotation window); each accepts 'sha256:<hex>' or bare hex"
        ),
    )
    rendezvous_server_tofu: bool = Field(
        default=False,
        description=(
            "Trust a discovery server's certificate on first use (TOFU); a later "
            "mismatch is refused as a possible man-in-the-middle"
        ),
    )
    map_data_port: bool = Field(
        default=False,
        description=(
            "Map the p2p data-plane TCP port with UPnP (opt-in; off by default). "
            "Only meaningful with a discovery server."
        ),
    )
    p2p_quic: bool = Field(
        default=True,
        description=(
            "Use the direct (UDP/QUIC) data plane: publish the udp candidate and "
            "try a hole-punched path before the relay (default: on). Requires a "
            "discovery server; disable to keep TCP and relay only."
        ),
    )
    mdns: bool = Field(
        default=True,
        description=(
            "Discover peers over mDNS on the local network (default: on). Set to "
            "false to use only the configured discovery servers (requires at least "
            "one HSYNC_RENDEZVOUS_SERVER_ENDPOINTS entry)."
        ),
    )

    # Server TLS Trust (ADR-0036): chain (default) or SSH-style pinning policies
    server_trust: Literal["auto", "chain", "ask", "accept-new", "strict", "none"] | None = Field(
        default=None,
        description="Sync-server TLS trust policy (default: chain)",
    )
    server_fingerprints: str | None = Field(
        default=None,
        description=(
            "Sync-server certificate fingerprint(s) to pin (comma-separated, up to two "
            "for a rotation window); each accepts 'sha256:<hex>' or bare hex"
        ),
    )
    server_tofu: bool = Field(
        default=False,
        description=(
            "Trust the sync-server certificate on first use (TOFU); a later mismatch "
            "is refused as a possible man-in-the-middle"
        ),
    )

    # P2P Rendezvous Settings
    peer_rendezvous_timeout: int | None = Field(
        default=None,
        ge=0,
        description="Peer rendezvous timeout in seconds (0 = wait indefinitely)",
    )
    heartbeat_interval: int | None = Field(
        default=None,
        ge=HEARTBEAT_INTERVAL_MIN,
        le=HEARTBEAT_INTERVAL_MAX,
        description="Heartbeat interval in seconds",
    )
    peer_timeout: int | None = Field(
        default=None,
        ge=PEER_TIMEOUT_MIN,
        le=PEER_TIMEOUT_MAX,
        description="Peer timeout in seconds",
    )
    rendezvous_server_refresh_interval: int | None = Field(
        default=None,
        ge=RENDEZVOUS_REFRESH_INTERVAL_MIN,
        le=RENDEZVOUS_REFRESH_INTERVAL_MAX,
        description="rdv/1 lease/query cadence in seconds (default 30)",
    )
    rendezvous_server_trust: Literal["auto", "ask", "accept-new", "strict", "none"] | None = Field(
        default=None,
        description="Rendezvous-server TLS trust policy (default: ask)",
    )
    rendezvous_transport: str = Field(
        default=RDV_TRANSPORT_DEFAULT,
        description=(
            "Transport(s) used to reach a rendezvous node: 'auto' (default) races "
            "QUIC/UDP (preferred) and TLS/TCP on the endpoint's port(s), 'quic' "
            "and 'tcp' use one transport only"
        ),
    )

    @field_validator("rendezvous_transport", mode="before")
    @classmethod
    def _validate_rendezvous_transport(cls, v: object) -> str:
        """Accept only the shared transport vocabulary (``auto``/``quic``/``tcp``)."""
        value = str(v).strip().lower()
        if value not in RDV_TRANSPORTS:
            allowed = ", ".join(RDV_TRANSPORTS)
            raise ValueError(f"rendezvous transport must be one of: {allowed}")
        return value

    never_master: bool = Field(
        default=False,
        description="Never become master in P2P mode (always remain a client/slave)",
    )
    p2p_trust: Literal["auto", "ask", "accept-new", "strict"] = Field(
        default="ask",
        description=(
            "P2P master trust policy: 'ask' (default: confirm an unknown master "
            "fingerprint on a terminal, fail closed without one), 'accept-new' "
            "(pin the first sighting silently) or 'strict' (require an explicit pin)"
        ),
    )
    p2p_serve_blocks: bool = Field(
        default=P2P_SERVE_BLOCKS_DEFAULT,
        description="Serve file blocks to other devices in P2P mode",
    )
    p2p_fetch_from_peers: bool = Field(
        default=P2P_FETCH_FROM_PEERS_DEFAULT,
        description="Fetch file blocks from other devices in P2P mode",
    )
    p2p_publish_inventory: bool = Field(
        default=P2P_PUBLISH_INVENTORY_DEFAULT,
        description="Publish this device's read-only inventory in P2P mode",
    )
    p2p_peer_read_cap: int = Field(
        default=P2P_PEER_READ_CAP_DEFAULT,
        ge=P2P_PEER_READ_CAP_MIN,
        le=P2P_PEER_READ_CAP_MAX,
        description="Maximum concurrent peer-seeder reads",
    )
    p2p_peer_sources_max: int = Field(
        default=P2P_PEER_SOURCES_MAX_DEFAULT,
        ge=P2P_PEER_SOURCES_MAX_MIN,
        le=P2P_PEER_SOURCES_MAX_MAX,
        description="Maximum unique peer sources attempted per file",
    )
    p2p_allow_unauthenticated_writes: bool = Field(
        default=False,
        description="Explicitly allow dangerous no-key P2P mutation requests",
    )
    p2p_allow_unauthenticated: bool = Field(
        default=False,
        description="Explicitly acknowledge running P2P without a shared key",
    )
    allow_deletions: bool = Field(
        default=False,
        description="Explicitly accept the deletion-risk confirmation",
    )

    # Sync Settings
    deletion_policy: Literal["propagate", "keep"] = Field(
        default=hsync_defaults.DELETION_POLICY_DEFAULT,
        description=(
            "What a deletion does: 'propagate' (default: local deletions are applied "
            "and propagated) or 'keep' (this device never deletes: local and remote "
            "deletions are ignored, an additive backup)"
        ),
    )
    compression_enabled: bool = Field(
        default=True, description="Enable zstd compression for file transfers"
    )
    delta_enabled: bool = Field(
        default=True, description="Enable rsync-style delta transfer (block-level sync)"
    )
    delta_min_file_size: int = Field(
        default=DELTA_MIN_FILE_SIZE,
        ge=0,
        description="Minimum file size in bytes for delta transfer (remote mode)",
    )
    delta_min_file_size_p2p: int = Field(
        default=DELTA_MIN_FILE_SIZE_P2P,
        ge=0,
        description="Minimum file size in bytes for delta transfer in P2P mode",
    )
    ignore_patterns: str = Field(
        default="",
        description="Comma-separated extra gitignore-style patterns (layered on .hsyncignore)",
    )

    # Sync Trash (ADR-0056)
    trash_enabled: bool = Field(
        default=True,
        description=(
            "Move applied deletions into the device-local trash instead of unlinking "
            "them, so they stay recoverable (0-cost restore; no wire change)"
        ),
    )
    trash_dir: str = Field(
        default="",
        description=(
            "Trash store root; empty means <state dir>/trash. "
            "Never place it inside a synced folder."
        ),
    )
    trash_retention_days: int = Field(
        default=hsync_defaults.TRASH_RETENTION_DAYS_DEFAULT,
        ge=0,
        le=hsync_defaults.TRASH_RETENTION_DAYS_MAX,
        description="Days a trashed file is kept before the sweep removes it (0 = no time limit)",
    )
    trash_max_size: int = Field(
        default=hsync_defaults.TRASH_MAX_SIZE_MB_DEFAULT * BYTES_PER_MB,
        ge=0,
        description=(
            "Byte budget for the whole trash store (0 = derive it from the hosting "
            "filesystem: a share of it, with a floor)"
        ),
    )

    # Transfer Settings
    max_concurrent_transfers: int | None = Field(
        default=None,
        ge=1,
        le=20,
        description="Maximum number of concurrent file transfers and inbound events applied at once (1-20)",
    )

    # Tombstone Configuration
    tombstone_ttl_days: int = Field(
        default=TOMBSTONE_TTL_DAYS_DEFAULT,
        ge=0,
        description="Days to retain deletion markers before garbage collection (0 = forever)",
    )

    # Mass-Deletion Guard
    mass_delete_guard: bool = Field(
        default=MASS_DELETE_GUARD_DEFAULT,
        description="Pause deletions when a cycle would remove too many local files",
    )
    mass_delete_threshold: int = Field(
        default=MASS_DELETE_THRESHOLD_DEFAULT,
        ge=0,
        description="Absolute number of deletions per cycle that trips the guard (0 = disabled)",
    )
    mass_delete_percent: int = Field(
        default=MASS_DELETE_PERCENT_DEFAULT,
        ge=0,
        le=100,
        description="Percentage of local files whose deletion trips the guard (0 = disabled)",
    )

    # Auto-Tuning
    autotune: bool = Field(
        default=True,
        description="Enable auto-tuning of timeout, retry and concurrency based on environment",
    )
    http_timeout: int | None = Field(
        default=None, ge=1, le=300, description="HTTP request timeout in seconds"
    )
    reconnect_delay: int | None = Field(
        default=None, ge=1, le=60, description="Reconnection delay in seconds"
    )
    transfer_retry_min_wait: float | None = Field(
        default=None, ge=0.1, description="Minimum per-file retry wait in seconds"
    )
    transfer_retry_max_wait: float | None = Field(
        default=None, ge=0.1, description="Maximum per-file retry wait in seconds"
    )

    # Connectivity Check Retry
    connectivity_retry_attempts: int | None = Field(
        default=None,
        ge=1,
        le=20,
        description="Server connectivity check retry attempts (1-20)",
    )
    connectivity_retry_min_wait: float | None = Field(
        default=None,
        ge=0.1,
        description="Minimum connectivity retry wait in seconds",
    )
    connectivity_retry_max_wait: float | None = Field(
        default=None,
        ge=0.1,
        description="Maximum connectivity retry wait in seconds",
    )

    @model_validator(mode="after")
    def _validate_rendezvous_server_pin_targets(self) -> "EnvSettings":
        """Fail fast when a pin names a server that is not configured.

        The field validators see one value each; only here are the pins and the
        endpoint list both available. Without this, a typo in
        ``HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS`` would surface as a traceback from
        ``run_sync`` instead of a clean startup failure.
        """
        raw = self.rendezvous_server_fingerprints
        if not raw:
            return self
        pins = parse_pin_map(raw, strict=True)
        if not pins:
            return self
        endpoints = parse_endpoint_list(
            self.rendezvous_server_endpoints, strict=True, default_port=RDV_DEFAULT_PORT
        )
        resolve_rendezvous_server_pins(pins, endpoints, default_port=RDV_DEFAULT_PORT)
        return self

    @model_validator(mode="after")
    def _validate_peer_timeout_relationship(self) -> "EnvSettings":
        """Enforce the anti-false-positive relationship between the two knobs.

        A peer is marked stale only after ``peer_timeout`` seconds without a
        heartbeat, so the timeout must stay at least twice the heartbeat
        cadence: a single missed announce (packet loss, transient congestion)
        must never demote a live peer and trigger a needless re-election.
        """
        heartbeat = (
            self.heartbeat_interval if self.heartbeat_interval is not None else HEARTBEAT_INTERVAL
        )
        peer_timeout = self.peer_timeout if self.peer_timeout is not None else PEER_TIMEOUT
        if peer_timeout < 2 * heartbeat:
            raise ValueError(
                f"HSYNC_PEER_TIMEOUT ({peer_timeout}s) must be at least 2x "
                f"HSYNC_HEARTBEAT_INTERVAL ({heartbeat}s)"
            )
        return self


@lru_cache
def get_env_settings() -> EnvSettings:
    """Get cached environment settings instance."""
    return EnvSettings()


# =============================================================================
# Environment Variables Getters (for late binding after env file loading)
# =============================================================================


def get_server_url() -> str | None:
    """Get the sync-server URL from environment."""
    return get_env_settings().server_url


def get_api_key() -> str:
    """Get API key from environment."""
    return get_env_settings().api_key.get_secret_value()


def get_stability_delay() -> int | None:
    """Get stability delay from environment."""
    return get_env_settings().stability_delay


def get_resync() -> int | None:
    """Get the periodic resync interval from environment.

    Returns ``None`` when unset (caller applies the default) and ``0``
    when explicitly disabled.
    """
    return get_env_settings().resync


def get_p2p_key() -> str | None:
    """Get P2P shared secret key from environment."""
    key = get_env_settings().p2p_key
    return key.get_secret_value() if key is not None else None


def get_p2p_passphrase() -> str | None:
    """Get the P2P shared password from the environment (derived to the key)."""
    passphrase = get_env_settings().p2p_passphrase
    return passphrase.get_secret_value() if passphrase is not None else None


def get_p2p_group() -> str | None:
    """Get P2P group name from environment."""
    return get_env_settings().p2p_group


def get_p2p_listen_port() -> int | None:
    """Get P2P port from environment."""
    return get_env_settings().p2p_listen_port


def get_rendezvous_server_endpoints() -> tuple[HostPort, ...]:
    """Get the ordered rendezvous-server endpoints from the environment.

    Parsed from ``HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`` with the shared
    ``hsync_common.endpoint.parse_endpoint_list`` SSOT and the channel default
    port applied, so ``a`` and ``a:443`` are one destination. An empty result
    means the mDNS-only plan.
    """
    endpoints = parse_endpoint_list(
        get_env_settings().rendezvous_server_endpoints,
        strict=True,
        default_port=RDV_DEFAULT_PORT,
    )
    return tuple(endpoints)


def get_rendezvous_server_extra_ports() -> tuple[int, ...]:
    """Extra UDP ports to try on each rendezvous-server endpoint (dial fallback).

    Parsed from ``HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS`` with the shared
    ``hsync_common.endpoint.parse_port_list`` SSOT (comma-separated, order
    preserved, invalid/duplicate entries dropped — the lenient env policy).
    Consumed by the rendezvous-server client so a client whose egress firewall blocks UDP
    443 can still reach the node on another port (e.g. 53) — the same node, one
    routing table.
    """
    raw = get_env_settings().rendezvous_server_extra_ports
    if not raw:
        return ()
    return parse_port_list(raw)


def _parse_fingerprint_list(raw: str | None) -> tuple[str, ...]:
    """Normalize a comma-separated pinned-fingerprint list, dropping invalid parts."""
    if not raw:
        return ()
    return tuple(
        normalized
        for part in raw.split(",")
        if (normalized := parse_fingerprint(part.strip())) is not None
    )


def resolve_rendezvous_server_pins(
    pins: FingerprintPins,
    endpoints: tuple[HostPort, ...],
    *,
    default_port: int | None = None,
) -> FingerprintPins:
    """Bind a parsed pin map to the configured endpoints (single source of truth).

    A pin must name a configured endpoint: a pin for an unknown endpoint is a
    configuration error, never a pin silently applied to something else. The
    unscoped shorthand (a bare fingerprint) is accepted only when exactly one
    endpoint is configured, where it is unambiguous.
    """
    keys = [endpoint_pin_key(endpoint.host, endpoint.port) for endpoint in endpoints]
    if not keys:
        raise ValueError("a fingerprint requires at least one discovery server endpoint")
    resolved: FingerprintPins = {}
    for raw_key, values in pins.items():
        # A pin key is normalized the same way the endpoint list is, so
        # ``b.example`` and ``b.example:443`` name one server, not two.
        key = raw_key
        if key != UNSCOPED_PIN_KEY:
            pinned = parse_host_port(key)
            key = endpoint_pin_key(pinned.host, pinned.port or default_port)
        if key == UNSCOPED_PIN_KEY:
            if len(keys) != 1:
                raise ValueError(
                    "a fingerprint without an endpoint is ambiguous with several "
                    "discovery servers; pin it as ENDPOINT=FINGERPRINT"
                )
            resolved[keys[0]] = values
            continue
        if key not in keys:
            raise ValueError(
                f"fingerprint pinned for {key!r}, which is not a configured discovery server"
            )
        resolved[key] = values
    return resolved


def get_rendezvous_server_pins() -> FingerprintPins:
    """Get the rendezvous-server pins, keyed by configured endpoint.

    Parsed with the shared ``hsync_common.protocol.pairing.parse_pin_map`` SSOT and
    bound to the endpoint list, so a pin can only ever describe a server the
    client actually dials.
    """
    pins = parse_pin_map(get_env_settings().rendezvous_server_fingerprints, strict=True)
    if not pins:
        return {}
    return resolve_rendezvous_server_pins(
        pins, get_rendezvous_server_endpoints(), default_port=RDV_DEFAULT_PORT
    )


def get_rendezvous_server_tofu() -> bool:
    """Get whether a discovery server's certificate is trusted on first use."""
    return get_env_settings().rendezvous_server_tofu


def get_map_data_port() -> bool:
    """Get whether the p2p data-plane TCP port is mapped with UPnP."""
    return get_env_settings().map_data_port


def get_p2p_quic() -> bool:
    """Get whether the direct (UDP/QUIC) data plane is enabled."""
    return get_env_settings().p2p_quic


def get_mdns_enabled() -> bool:
    """Get whether mDNS local-network discovery is enabled (default: on)."""
    return get_env_settings().mdns


def get_peer_rendezvous_timeout() -> int | None:
    """Get the peer-rendezvous wait from the environment (0 = wait indefinitely)."""
    return get_env_settings().peer_rendezvous_timeout


def get_heartbeat_interval() -> int | None:
    """Get heartbeat interval from environment."""
    return get_env_settings().heartbeat_interval


def get_peer_timeout() -> int | None:
    """Get peer timeout from environment."""
    return get_env_settings().peer_timeout


def get_rendezvous_server_refresh_interval() -> int | None:
    """Get the rdv/1 lease/query cadence from the environment."""
    return get_env_settings().rendezvous_server_refresh_interval


def get_rendezvous_server_trust() -> str | None:
    """Get the rendezvous-server TLS trust policy from the environment (ADR-0035)."""
    return get_env_settings().rendezvous_server_trust


def get_rendezvous_transport() -> str:
    """Get the rendezvous-server transport selector (``auto``/``quic``/``tcp``).

    Validated at settings-load time against the shared vocabulary
    (``hsync_common.constants.RDV_TRANSPORTS``), so an invalid value fails fast
    instead of surfacing mid-dial as an unreachable node.
    """
    return get_env_settings().rendezvous_transport


def get_server_trust() -> str | None:
    """Get the sync-server TLS trust policy from the environment (see ADR-0036)."""
    return get_env_settings().server_trust


def get_server_fingerprints() -> tuple[str, ...]:
    """Get the pinned server fingerprints (validated, up to two, normalized)."""
    return _parse_fingerprint_list(get_env_settings().server_fingerprints)


def get_server_tofu() -> bool:
    """Get whether the server certificate is trusted on first use."""
    return get_env_settings().server_tofu


def get_tombstone_ttl_days() -> int:
    """Get tombstone retention window in days from environment (late binding)."""
    return get_env_settings().tombstone_ttl_days


def get_never_master() -> bool:
    """Get never-master mode from environment."""
    return get_env_settings().never_master


def get_p2p_trust() -> str:
    """Get the P2P master trust policy from the environment (default ``ask``)."""
    return get_env_settings().p2p_trust


def get_p2p_serve_blocks() -> bool:
    """Get whether this device serves file blocks to peers (``HSYNC_P2P_SERVE_BLOCKS``)."""
    return get_env_settings().p2p_serve_blocks


def get_p2p_fetch_from_peers() -> bool:
    """Get whether P2P peer fetching is enabled (``HSYNC_P2P_FETCH_FROM_PEERS``)."""
    return get_env_settings().p2p_fetch_from_peers


def get_p2p_publish_inventory() -> bool:
    """Get whether P2P inventory publishing is enabled (``HSYNC_P2P_PUBLISH_INVENTORY``)."""
    return get_env_settings().p2p_publish_inventory


def get_p2p_peer_read_cap() -> int:
    """Get the peer seeder's concurrent read cap."""
    return get_env_settings().p2p_peer_read_cap


def get_p2p_peer_sources_max() -> int:
    """Get the maximum peer CIDs attempted for one file."""
    return get_env_settings().p2p_peer_sources_max


def get_p2p_allow_unauthenticated_writes() -> bool:
    """Get the explicit dangerous opt-in for keyless P2P writes."""
    return get_env_settings().p2p_allow_unauthenticated_writes


def get_p2p_allow_unauthenticated() -> bool:
    """Get the explicit acknowledgement for keyless P2P operation."""
    return get_env_settings().p2p_allow_unauthenticated


def get_allow_deletions() -> bool:
    """Get the explicit acceptance of the deletion-risk confirmation."""
    return get_env_settings().allow_deletions


# Values accepted by ``--deletion-policy`` / ``HSYNC_DELETION_POLICY``.
DELETION_POLICIES: tuple[str, ...] = hsync_defaults.DELETION_POLICIES


def deletions_are_kept(config: Mapping[str, object] | None = None) -> bool:
    """Whether this run must never delete (``DELETION_POLICY=keep``).

    The single read site for the policy: the watcher, the inbound event
    dispatcher, the p2p master and the reconciliation all ask this question, so
    the two directions cannot drift apart (``keep`` means *no* deletion on this
    device; ``propagate`` lets deletions converge both ways).
    """
    active = CONFIG if config is None else config
    return active.get("DELETION_POLICY", "propagate") == "keep"


def get_deletion_policy() -> str:
    """Get the deletion policy from the environment (default ``propagate``)."""
    return get_env_settings().deletion_policy


def get_trash_enabled() -> bool:
    """Whether applied deletions move into the device-local trash (ADR-0056)."""
    return get_env_settings().trash_enabled


def get_trash_dir() -> str:
    """Trash store root from the environment (empty = ``<state dir>/trash``)."""
    return get_env_settings().trash_dir


def get_trash_retention_days() -> int:
    """Retention window of the trash store in days (0 = no time limit)."""
    return get_env_settings().trash_retention_days


def get_trash_max_size() -> int:
    """Byte budget of the trash store (0 = derived from the hosting filesystem)."""
    return get_env_settings().trash_max_size


def resolve_deletion_policy(value: str | None) -> Literal["propagate", "keep"]:
    """Resolve the effective policy (flag > env > default) and validate it.

    The CLI validates the flag too, for a usage error instead of a traceback;
    this is the single place that guarantees the resolved value is one the
    engine understands.

    Raises:
        ValueError: the value is not one of :data:`DELETION_POLICIES`.
    """
    policy = value or get_deletion_policy()
    if policy not in DELETION_POLICIES:
        allowed = ", ".join(DELETION_POLICIES)
        raise ValueError(f"invalid deletion policy {policy!r}; use {allowed}")
    return cast(Literal["propagate", "keep"], policy)


def get_compression_enabled() -> bool:
    """Get compression enabled setting from environment."""
    return get_env_settings().compression_enabled


def get_delta_enabled() -> bool:
    """Get delta transfer enabled setting from environment."""
    return get_env_settings().delta_enabled


def get_delta_min_file_size() -> int:
    """Get the minimum file size for delta transfer (remote mode)."""
    return get_env_settings().delta_min_file_size


def get_delta_min_file_size_p2p() -> int:
    """Get the minimum file size for delta transfer in P2P mode."""
    return get_env_settings().delta_min_file_size_p2p


def get_ignore_patterns() -> list[str]:
    """Return extra gitignore patterns parsed from the env variable.

    The env value is a comma-separated string; empty entries are
    dropped and surrounding whitespace is stripped.
    """
    raw = get_env_settings().ignore_patterns or ""
    return [p.strip() for p in raw.split(",") if p.strip()]


def get_mass_delete_guard() -> bool:
    """Get the mass-deletion guard on/off setting from environment."""
    return get_env_settings().mass_delete_guard


def get_mass_delete_threshold() -> int:
    """Get the absolute mass-deletion threshold from environment."""
    return get_env_settings().mass_delete_threshold


def get_mass_delete_percent() -> int:
    """Get the percentage mass-deletion threshold from environment."""
    return get_env_settings().mass_delete_percent


def get_max_concurrent_transfers() -> int | None:
    """Get max concurrent transfers from environment (None = use default)."""
    return get_env_settings().max_concurrent_transfers


def get_autotune_enabled() -> bool:
    """Get auto-tuning on/off setting from environment."""
    return get_env_settings().autotune


def get_http_timeout() -> int | None:
    """Get HTTP timeout from environment (None = use default)."""
    return get_env_settings().http_timeout


def get_reconnect_delay() -> int | None:
    """Get reconnection delay from environment (None = use default)."""
    return get_env_settings().reconnect_delay


def get_transfer_retry_min_wait() -> float | None:
    """Get minimum per-file retry wait from environment (None = use default)."""
    return get_env_settings().transfer_retry_min_wait


def get_transfer_retry_max_wait() -> float | None:
    """Get maximum per-file retry wait from environment (None = use default)."""
    return get_env_settings().transfer_retry_max_wait


def get_connectivity_retry_attempts() -> int | None:
    """Get connectivity check retry attempts from environment (None = use default)."""
    return get_env_settings().connectivity_retry_attempts


def get_connectivity_retry_min_wait() -> float | None:
    """Get minimum connectivity retry wait from environment (None = use default)."""
    return get_env_settings().connectivity_retry_min_wait


def get_connectivity_retry_max_wait() -> float | None:
    """Get maximum connectivity retry wait from environment (None = use default)."""
    return get_env_settings().connectivity_retry_max_wait


# =============================================================================
# Configuration TypedDict
# =============================================================================


class ApiEndpoints(TypedDict):
    """API endpoint URLs."""

    buckets: str  # REST API base URL for bucket operations
    events: str  # WebSocket URL for real-time events


# RequestHeaders uses functional syntax because keys contain hyphens
RequestHeaders = TypedDict(
    "RequestHeaders",
    {
        "accept": str,
        "Authorization": str,
        "X-Client-Name": str,
        "X-Client-Version": str,
        "X-Protocol-Version": str,
        "X-Client-Id": NotRequired[str],
    },
)


class HsyncConfig(TypedDict):
    """
    Complete configuration structure for HSYNC Client.

    This TypedDict documents the expected structure of the CONFIG
    dictionary used throughout the application.
    """

    # API endpoints
    API: ApiEndpoints
    # Unique client identifier for this session
    CID: str
    # Dry-run mode flag
    DRYRUN: bool
    UPLOAD_JOURNAL: bool
    # Local directory path to sync
    LOCAL_BUCKET: str
    # Log file path (optional)
    LOGFILE: str | None
    # Skip SSL verification flag
    NO_VERIFY_SSL: bool
    HTTP2_HUB: NotRequired[str | None]
    HTTP3_HUB: NotRequired[str | None]
    # Custom CA certificate path (optional)
    CA_CERT: str | None
    # Quiet mode flag
    QUIET: bool
    # Remote bucket name on server
    REMOTE_BUCKET: str
    # API key resolved at startup (from --api-key-fd pipe or HSYNC_API_KEY env)
    API_KEY: str
    # HTTP request headers
    REQUEST_HEADERS: RequestHeaders
    # Reconnection delay in seconds
    RECONNECT_DELAY: int
    # Periodic resync interval in seconds (optional)
    RESYNC: int | None
    # Filter path for subdirectory sync (optional)
    FILTER_PATH: str | None
    # File stability delay in seconds
    STABILITY_DELAY: int
    # HTTP request timeout in seconds
    HTTP_TIMEOUT: int
    # Maximum wait timeout for file stability in seconds
    MAX_WAIT_TIMEOUT: int
    # P2P mode flag
    P2P_MODE: bool
    # P2P port for master server
    P2P_LISTEN_PORT: int
    # Peer rendezvous timeout in seconds for P2P mode (0 = wait indefinitely)
    PEER_RENDEZVOUS_TIMEOUT: int
    # Heartbeat interval in seconds for P2P mode
    HEARTBEAT_INTERVAL: int
    # rdv/1 lease/query cadence in seconds (default 30; rendezvous-server plan only)
    RENDEZVOUS_SERVER_REFRESH_INTERVAL: int
    # Peer timeout in seconds for P2P mode
    PEER_TIMEOUT: int
    # P2P shared secret key for authentication (None = no auth)
    P2P_KEY: str | None
    # P2P group name for peer filtering (None = no filtering)
    P2P_GROUP: str | None
    # One-shot run: a single sync cycle then exit (False = continuous, the default)
    ONE_SHOT: bool
    # Prefer this client as master in P2P mode
    P2P_PREFER_MASTER: bool
    # Never let this client become master in P2P mode (always client/slave)
    P2P_NEVER_MASTER: bool
    # P2P master trust policy (ADR-0040; default ask)
    P2P_TRUST: TrustPolicy
    # Peer-assisted download requester/seeder controls
    P2P_SERVE_BLOCKS: bool
    P2P_FETCH_FROM_PEERS: bool
    P2P_PUBLISH_INVENTORY: bool
    P2P_PEER_READ_CAP: int
    P2P_PEER_SOURCES_MAX: int
    # Rendezvous-server endpoints, ordered, each carrying its own port
    # (empty = mDNS-only plan)
    RENDEZVOUS_SERVER_ENDPOINTS: tuple[HostPort, ...]
    # Extra UDP ports to try on each rendezvous-server endpoint (dial fallback)
    RENDEZVOUS_SERVER_EXTRA_PORTS: tuple[int, ...]
    # Rendezvous-server transport selector: ``auto`` (race QUIC/UDP and TLS/TCP,
    # QUIC preferred), ``quic`` or ``tcp`` (one transport only).
    RENDEZVOUS_TRANSPORT: str
    # Rendezvous-server certificate fingerprint(s) to pin (up to two for a rotation window)
    RENDEZVOUS_SERVER_PINS: FingerprintPins
    # Rendezvous-server TLS trust policy (ADR-0035; default ask)
    RENDEZVOUS_SERVER_TRUST: TrustPolicy
    # Dangerous explicit opt-in: permit keyless mutation requests
    P2P_ALLOW_UNAUTHENTICATED_WRITES: bool
    # Explicit acknowledgement: run P2P without a shared key
    P2P_ALLOW_UNAUTHENTICATED: bool
    # Explicit acceptance: bypass the deletion-risk confirmation
    ALLOW_DELETIONS: bool
    # Map the p2p data-plane TCP port with UPnP (plan default: on only with a
    # discovery servers)
    MAP_DATA_PORT: bool
    # Direct (UDP/QUIC) data plane: udp candidate + hole punching + direct tier
    P2P_QUIC: bool
    # Discover peers over mDNS on the local network (False = discovery servers only)
    MDNS_ENABLED: bool
    # Master certificate fingerprint for HTTPS verification (set at runtime)
    MASTER_CERT_FINGERPRINT: str | None
    # Server TLS trust policy (ADR-0036; default chain) and explicit pins
    SERVER_TRUST: TrustPolicy
    SERVER_FINGERPRINTS: tuple[str, ...]
    # Server certificate fingerprint for HTTPS verification (set at runtime)
    SERVER_CERT_FINGERPRINT: str | None
    # What a deletion does on this device (see deletions_are_kept)
    DELETION_POLICY: Literal["propagate", "keep"]
    # Enable zstd compression for file transfers
    COMPRESSION_ENABLED: bool
    # Server compression capability (set at runtime after handshake)
    SERVER_COMPRESSION_ENABLED: bool
    # Enable rsync-style delta transfer (block-level sync)
    DELTA_ENABLED: bool
    # Peer delta capability (set at runtime after handshake / master election)
    SERVER_DELTA_ENABLED: bool
    # Remote authority advertises lossy (owner-write/read-only only) modes
    # (set at runtime from the handshake / master election)
    REMOTE_READONLY_PERMISSIONS: bool
    # CLI override for the minimum file size for delta transfer, remote mode
    # (None = use HSYNC_DELTA_MIN_FILE_SIZE / built-in default)
    DELTA_MIN_FILE_SIZE: int | None
    # CLI override for the minimum file size for delta transfer, P2P mode
    # (None = use HSYNC_DELTA_MIN_FILE_SIZE_P2P / built-in default)
    DELTA_MIN_FILE_SIZE_P2P: int | None
    # Sync direction: "bidirectional", "upload-only", or "download-only"
    SYNC_DIRECTION: str
    # Maximum upload bandwidth in bytes per second (None = unlimited)
    MAX_BANDWIDTH_UPLOAD: int | None
    # Maximum download bandwidth in bytes per second (None = unlimited)
    MAX_BANDWIDTH_DOWNLOAD: int | None
    # Minimum free disk space in bytes before sync (0 = disabled); the CLI flag
    # and the desktop use a size string such as "500MB", parsed by
    # ``hsync_common.format.parse_size``.
    MIN_FREE_DISK_SPACE: int
    # Absolute cap in bytes on a single inbound file, applied on top of the
    # peer-declared size as min(declared, MAX_INBOUND_SIZE) — anti
    # decompression-bomb (0 = disabled, cap = declared size only)
    MAX_INBOUND_SIZE: int
    # Extra gitignore-style patterns layered on top of .hsyncignore
    IGNORE_PATTERNS: list[str]
    # Mass-deletion guard: pause deletions over a count/percentage threshold
    MASS_DELETE_GUARD: bool
    # Absolute number of deletions per cycle that trips the guard (0 = disabled)
    MASS_DELETE_THRESHOLD: int
    # Percentage of local files whose deletion trips the guard (0 = disabled)
    MASS_DELETE_PERCENT: int
    # Sync trash (ADR-0056): device-local store for the files this cycle deletes
    TRASH_ENABLED: bool
    TRASH_DIR: str
    TRASH_RETENTION_DAYS: int
    TRASH_MAX_SIZE: int
    # Maximum number of concurrent file transfers (downloads/uploads)
    MAX_CONCURRENT_TRANSFERS: int
    # Per-file transfer retry attempts (default 3, no CLI override in v1)
    TRANSFER_RETRY_ATTEMPTS: int
    # Minimum per-file retry wait in seconds (exponential backoff floor)
    TRANSFER_RETRY_MIN_WAIT: float
    # Maximum per-file retry wait in seconds (exponential backoff ceiling)
    TRANSFER_RETRY_MAX_WAIT: float
    # Server connectivity check retry attempts
    CONNECTIVITY_RETRY_ATTEMPTS: int
    # Minimum connectivity retry wait in seconds (exponential backoff floor)
    CONNECTIVITY_RETRY_MIN_WAIT: float
    # Maximum connectivity retry wait in seconds (exponential backoff ceiling)
    CONNECTIVITY_RETRY_MAX_WAIT: float
    # Auto-tuning enabled flag (set at runtime, not from env/CLI directly)
    AUTOTUNE_ENABLED: bool
    # Cached storage type from autotune probes (set at runtime for per-cycle refresh)
    AUTOTUNE_STORAGE_TYPE: str
    # Network class from the last autotune RTT probe to the master (set at
    # runtime; absent/"unknown" until measured). Tunes the slave WSS liveness
    # timeouts (see ``constants.WS_*``).
    P2P_NET_CLASS: str
    # Tuning keys resolved from autotune/default at startup (not CLI/env) —
    # the P2P post-rendezvous refresh may re-derive only these
    AUTOTUNE_MANAGED_KEYS: list[str]


# =============================================================================
# Global Configuration
# =============================================================================

# Global configuration dictionary (populated at runtime by main())
CONFIG: HsyncConfig = cast(HsyncConfig, {})

# Global debug flag
DEBUG: bool = False


def set_config(config: HsyncConfig) -> None:
    """
    Set the global configuration.

    Updates the global CONFIG dictionary in-place to ensure all modules
    that imported CONFIG directly will see the updated values.

    Args:
        config: The configuration dictionary to use.
    """
    cast(dict[str, Any], CONFIG).clear()
    CONFIG.update(config)


def set_debug(debug: bool) -> None:
    """
    Set the global debug flag.

    Args:
        debug: Whether debug mode is enabled.
    """
    global DEBUG
    DEBUG = debug


def is_debug() -> bool:
    """
    Check if debug mode is enabled.

    Returns:
        True if debug mode is enabled.
    """
    return DEBUG
