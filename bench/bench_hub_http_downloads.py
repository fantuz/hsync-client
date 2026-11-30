# SPDX-License-Identifier: BSD-3-Clause
"""Compare verified HTTPS downloads from a running hub using one curl build."""

import argparse
import hashlib
import json
import os
import random
import re
import statistics
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.parse import quote, urlencode, urlsplit

PROTOCOLS = {"1.1": "--http1.1", "2": "--http2", "3": "--http3-only"}


def batch(args, files, protocol, workers, root, token):
    command = [
        "curl",
        "-q",
        "--silent",
        "--show-error",
        "--fail",
        "--globoff",
        "--noproxy",
        "*",
        "--compressed",
        "--header",
        "@-",
        "--parallel",
        "--parallel-max",
        str(workers),
        "--write-out",
        "%{http_code} %{http_version} %{conn_id}\\n",
        "--max-time",
        str(args.timeout),
        PROTOCOLS[protocol],
    ]
    if args.ca:
        command.extend(["--cacert", str(args.ca)])
    endpoint = (
        args.url.rstrip("/") + "/api/v1/buckets/" + quote(args.bucket, safe="") + "/files/download"
    )
    for index in range(args.requests):
        filename, _ = files[index % len(files)]
        dest = root / str(index)
        dest.unlink(missing_ok=True)
        command.extend(
            ["--output", str(dest), "--url", endpoint + "?" + urlencode({"filename": filename})]
        )
    started = time.perf_counter()
    run = subprocess.run(
        command,
        input=f"Authorization: Bearer {token}\n",
        text=True,
        capture_output=True,
        check=False,
    )
    elapsed = time.perf_counter() - started
    if run.returncode:
        raise RuntimeError(f"curl exited with {run.returncode}: {run.stderr.strip()}")
    rows = [s.split() for s in run.stdout.splitlines()]
    if len(rows) != args.requests or any(len(r) != 3 or r[:2] != ["200", protocol] for r in rows):
        raise RuntimeError(f"Expected {args.requests} HTTP 200 responses over HTTP/{protocol}")
    for index in range(args.requests):
        with (root / str(index)).open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        if digest != files[index % len(files)][1]:
            raise RuntimeError(f"SHA-256 mismatch on download {index}")
    return args.requests / elapsed, len({r[2] for r in rows})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url", help="HTTPS origin or base URL")
    parser.add_argument("bucket")
    parser.add_argument(
        "manifest", type=Path, help="JSON object mapping remote filenames to SHA-256"
    )
    parser.add_argument("--ca", type=Path, help="PEM file for a private CA")
    parser.add_argument("--workers", nargs="+", type=int, default=[16, 32])
    parser.add_argument("--requests", type=int, default=128)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--protocols", choices=PROTOCOLS, nargs="+", default=list(PROTOCOLS))
    args = parser.parse_args()
    url = urlsplit(args.url)
    if (
        url.scheme != "https"
        or not url.hostname
        or url.username
        or url.password
        or url.query
        or url.fragment
    ):
        parser.error("Supply an HTTPS base URL without credentials, query or fragment")
    if min(args.requests, args.rounds, *args.workers, args.timeout) <= 0:
        parser.error("Counts and timeouts must be positive")
    token = os.environ.get("HSYNC_API_KEY", "")
    if not token or "\n" in token or "\r" in token:
        parser.error("Set HSYNC_API_KEY to a single-line, read-only bucket credential")
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    if (
        not isinstance(manifest, dict)
        or not manifest
        or not all(
            name and isinstance(sha, str) and re.fullmatch(r"[0-9a-fA-F]{64}", sha)
            for name, sha in manifest.items()
        )
    ):
        parser.error("The manifest must map filenames to 64-digit SHA-256 digests")
    files = [(name, sha.lower()) for name, sha in manifest.items()]
    rng = random.Random(1954)
    with tempfile.TemporaryDirectory() as directory:
        for workers in args.workers:
            rates = {p: [] for p in args.protocols}
            for rep in range(args.rounds):
                order = list(rates)
                rng.shuffle(order)
                for protocol in order:
                    rate, peers = batch(args, files, protocol, workers, Path(directory), token)
                    rates[protocol].append(rate)
                    print(
                        f"workers={workers} http={protocol} round={rep + 1} files/s={rate:.2f} connections={peers}",
                        flush=True,
                    )
            for protocol, values in rates.items():
                print(
                    f"workers={workers} http={protocol} median_files/s={statistics.median(values):.2f}"
                )


if __name__ == "__main__":
    main()
