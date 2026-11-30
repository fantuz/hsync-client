# Hub transfer recovery and protocol measurements

These November 2026 measurements use the HSYNC 1.2.0-rc.1 server application
(`7b9326a`) with a Hypercorn 0.18.0 TLS listener on Linux. The server package
continues to use its existing launcher. HTTP/2 is an opt-in client transport.
HTTP/3 was evaluated with curl against the lab listener.

## What survives a disconnect

One hub process was terminated with four file operations in flight on the
same HTTP/2 connection. The restarted hub opened the same storage. Each
operation went through the client transfer functions, and all four final files
matched their expected SHA-256.

| File state when the connection closed | Observed recovery |
| --- | --- |
| The hub had committed an 8 KiB upload, but its 201 response had never reached the client | The client queried the file status, saw the matching content and finished without a second POST. |
| A 12 KiB upload had no saved prefix | The hub reported `new` and the client sent the whole file. |
| A 2 MiB upload had an acknowledged prefix of 2,088,960 bytes | The client queried the current offset and sent the remaining 8 KiB. |
| A 4 MiB download was writing a partial file beside an existing destination | The destination still held its original contents at the interruption. The client resumed with an identity-encoded Range request and replaced the destination after validating the result. |

An HTTP/2 stream ID identifies an exchange on one connection. A
`GOAWAY` last-stream ID or `RST_STREAM(REFUSED_STREAM)` can identify requests
the peer did not process. An interrupted POST on a possibly processed stream can also
have committed before the reply was lost. A `WINDOW_UPDATE` grants capacity to
send more bytes. None of these frames confirms that a particular file version
has been written to storage. See [RFC 9113 §§6.8, 6.9 and 8.7](https://www.rfc-editor.org/rfc/rfc9113.html).

Within an interrupted upload's retry budget, the client resolves its state by
bucket, relative path, size and expected SHA-256. The hub checks the digest
before reporting a completed file. A partial offset describes the length the
hub currently holds. The final assembled hash still has to match. If status
cannot be confirmed, that attempt fails without sending another file body.
A full sync can later reconcile the two listings. The four-file experiment
covered a hub process restart on the same storage. It did not test power loss
or persistence of an unfinished client's state across process restarts.

### Client restart pilot

For recovery across client restarts, persist a small per-file journal entry in
the existing client state database **before the first ambiguous write**. Key it
by hub identity, bucket, path and intended version, and store the expected size
and SHA-256. On restart, reconcile pending entries with the hub. Treat any
saved offset as a hint and verify the source version before resuming. Retire
the entry only after confirmation of the intended version. Keep retry state
separate for each file.

For large uploads that must resume from a known boundary, the hub can
acknowledge bounded chunks with an upload ID, offset and verified prefix or
chunk digest. Publish the final version only after checking its full digest.
The present multipart handler may have no checkpoint for an interrupted
initial request. It currently re-reads the existing prefix when appending, so a
fixed-size chunk protocol would also need to avoid repeatedly hashing that
prefix. The [client restart pilot](hub-journal-pilot.md) exercises the journal separately
from the sync engine. The chunk protocol remains a proposal.

## HTTP/2 upload windows

Each row is the median of five warmed 4 MiB uploads in randomized condition
order with 20 ms of added round-trip delay, one worker, compression disabled
and RAM-backed storage. The test instrumented the client and verified the
receive credit advertised by the listener. Every published file passed SHA-256.

| Stream receive window | Connection receive window | Upload MiB/s | Times sender waited for credit |
| ---: | ---: | ---: | ---: |
| 65,535 B | 65,535 B | 2.72 | 125 |
| 1 MiB | 65,535 B | 2.73 | 126 |
| 65,535 B | 1 MiB | 2.74 | 125 |
| 256 KiB | 256 KiB | 9.21 | 31 |
| 1 MiB | 1 MiB | 17.58 | 7 |

On uploads, the receiving server or TLS proxy grants both credits. The stream
limit is advertised through `SETTINGS_INITIAL_WINDOW_SIZE`. The connection
window grows through `WINDOW_UPDATE`. Larger advertised windows permit more
outstanding data, so a deployment needs a memory budget and stream/concurrency
limits. The test used a lab-only listener adjustment. It does not change
installed server defaults.

## Higher concurrency and HTTP/3

The HSYNC client ran five warmed batches of 128 individual 4 KiB downloads per
cell. Each response was verified against its file's SHA-256. Median rates count
successful transfers only. These transport measurements exclude the sync
engine's subsequent per-file recovery.

| Workers | Loopback HTTP/1.1 | Loopback HTTP/2 | +20 ms RTT HTTP/1.1 | +20 ms RTT HTTP/2 |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 175.6 | 164.3 | 168.6 | 139.0 |
| 32 | 172.1 | 172.0 | 170.1 | 151.7 |

Units are files/s. HTTP/1.1 completed all 2,560 requests. Six HTTP/2 attempts
ended with a connection error. All bodies counted as successful passed their
digest check.

For the three-protocol comparison, curl 8.14.1 used the same server application
and build of curl for all protocols. Each cell measures five batches of 128
downloads. A new process and fresh connections were used for each batch.
The latency relay added 10 ms in each direction on TCP or UDP. The link was
unconstrained in bandwidth and no packet loss was deliberately introduced.

| Link | Parallel requests | HTTP/1.1 files/s | HTTP/2 files/s | HTTP/3 files/s |
| --- | ---: | ---: | ---: | ---: |
| Loopback | 16 | 168.6 | 167.9 | 133.5 |
| Loopback | 32 | 161.4 | 153.6 | 131.2 |
| +20 ms RTT | 16 | 166.1 | 166.6 | 134.3 |
| +20 ms RTT | 32 | 162.0 | 154.7 | 139.3 |

All 7,680 downloads in the curl comparison passed SHA-256. For the separate
4 MiB multipart upload test, HTTP/3 committed 0/10 files on loopback and 4/10
with added delay. HTTP/1.1 and HTTP/2 each committed all 20. An HTTP 202
counted as partial. A 400 counted as a rejection.

In a separate fixed-body check, the 32 KiB H3 upload passed. For 1 MiB and
4 MiB, the HTTP/3 listener delivered fewer multipart bytes to the application
than curl reported sending. The stored partials had the wrong prefix digest.
Resuming from their offsets produced a checksum rejection, and the hub did
not publish either file. The HTTP/2 control delivered each multipart body
byte for byte. A separate aioquic digest-only receiver also received the same
serialized HTTP/3 bodies intact, including the 4 MiB file. This narrows the
problem to the tested serving path, without identifying the faulty component. H3 uploads need a passing integrity test before consideration
as a sync transport.

To repeat the read-only download comparison, see the
[benchmark command](../../bench/README.md#compare-hub-http-transports).
