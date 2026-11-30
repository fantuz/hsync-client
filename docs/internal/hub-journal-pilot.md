# Does a pending-upload journal earn its cost?

The November 2026 pilot tested two reasons to remember an upload across a
client restart. A client can identify the few files it needs to check, and it
can ask the hub what happened before sending any of their bytes again. The
ordinary full sync already avoided a duplicate in the lost-response control.
For unattended bulk uploads, the batched design merits further testing. The
journal lives in the benchmark tooling. An installed client incurs no writes
for this pilot.

## What the client already persisted

On the pre-HTTP/2 client (`7f0a5a1`), a per-folder SQLite database held folder
identity, counters, file-version and merge information, and deletion markers.
SQLite used full synchronization and requested write-ahead logging, with a
rollback-log fallback. A full sync batched dirty merge-state writes until its
flush. The real-time transfer path could flush after a file. A local edit can
advance file-version state before sending. Its presence alone cannot prove
that the hub committed those bytes.

A restarting full sync compared local and remote inventories, including
deletions. An upload could separately ask the hub about a filename, size and
SHA-256 and resume a saved prefix. Ordinary content uploads below 1 MiB skipped
that preflight. Downloads had their own partial-file and digest checks. There
was no durable list of uploads awaiting a response. The HTTP/2 retry in this
PR remembers an uncertain result while the same client is running.

## What survived termination

A loopback Hypercorn TLS listener served the unmodified HSYNC server
application (`7b9326a`). Each replacement client was a new process.
The pilot committed the target, path, expected source version, size and SHA-256
before sending. Recovery checked the source again before contacting the same
hub. The harness counted actual POSTs and checked the hub's final files by
SHA-256. An offset came from the hub at recovery time.

| State at interruption | Observed after restart |
| --- | --- |
| Hub committed an 8 KiB file and the client never received the 201 | One status query, zero file POSTs. Killing and restarting the hub as well gave the same outcome on the same storage. |
| Hub accepted 16,384 bytes of a 131,072-byte file | One POST starting at byte 16,384. The assembled file matched the original. |
| First multipart body stopped before a prefix was saved | The hub reported `new`. One POST started at offset zero. |
| Hub status temporarily returned 503 | Zero file POSTs. The row survived until a later process confirmed the file and cleared it. |
| Source disappeared, or its contents changed with identical size and mtime | Zero requests to the hub. Both rows stayed pending for ordinary reconciliation. |
| A restarted client explicitly re-offered the committed 8 KiB file without the pilot | The pre-PR HTTP/1.1 client and the PR's HTTP/2 client each issued a second POST. The hub recognized the duplicate with 409. |
| The normal full-sync command restarted against that same state | Both clients listed the bucket and issued zero file POSTs. |

A separate group test registered **16 files in one transaction**. The first
client died before retiring any entries. A replacement using four workers
confirmed six completed files, resumed three from 4,096-byte prefixes, and
sent five from scratch. The other two sources had changed or disappeared.
That client died after the transfers and before its group completion commit.
A third client sent **zero** file POSTs, verified the 14 completed files, and
left exactly the two unresolved rows. The hub held all 14 expected digests
and neither stale file.

The eight storage tests also exercised folder, hub and bucket isolation,
late acknowledgements after replacement, rollback of a partly applied
batch and process exit during completion. These experiments cover process
termination with the OS still running. Disk power loss, NAS semantics,
concurrent writers to the same path and remote permission/version conflicts
remain outside the measurements.

## What the extra writes cost

The cost-only benchmark ran five rounds of 512 files on a virtual Linux ext4
volume. WAL and `synchronous=FULL` were enabled. Committing the intent and its
completion separately per file cost a median **1.92 ms/file**. Sharing those
two commits across 16 files cost **0.128 ms/file**, about 15 times less. FULL
syncs the WAL at each transaction commit. [SQLite synchronous settings](https://www.sqlite.org/pragma.html#pragma_synchronous)

The end-to-end test used the real client upload function, a warm HTTP/2 TLS
connection to the local hub, and the same ext4 volume. Each mode used the
same 16-file scheduling boundaries, same source contents, and usual final
sync-state flush. Both journal modes used a table in the test folder's
existing state database. Six permutations balanced the order of the three
modes. Timings include retries and exclude dataset setup, TLS warm-up and
post-run verification. All 3,672 uploads in the table passed SHA-256.

| Workload | Journal off | Two commits per file | Two commits per group of up to 16 |
| --- | ---: | ---: | ---: |
| 96 × 4 KiB, one worker | 1.791 s | 1.942 s | 1.817 s |
| 96 × 4 KiB, 16 workers | 1.431 s | 1.619 s | 1.492 s |
| 12 × 1 MiB, one worker | 0.756 s | 0.771 s | 0.757 s |

Values are median batch elapsed times. For small files, batching added about
1.5% with one worker and 4.3% with 16 workers in this run. One concurrent
journal-off batch took 62 s after transport timeouts. Small differences,
particularly the single-worker 1 MiB result, are within run-to-run variation.
The table measures ordinary uploads. Restarting with pending entries adds a
fresh source hash and a hub status query per eligible file.

### Sixteen simultaneous 1 MiB uploads

This workload exposed an HTTP/2 failure with the journal both off and on.
During the initial sweep, 15 of 18 batches returned results before an
uncaught exception in the client's HTTP/2 header encoder stopped the run.
The observed error was `RuntimeError: deque mutated during iteration`.
Other attempts logged disconnects and timeouts. A single exception does
not establish the cause of every failed upload.

A fresh sweep counted all 288 attempts per protocol. Each cell below covers
96 files across six batches. The follow-up independently hashed every
published target, including any whose client reported failure.

| Verified completed uploads | Journal off | Per-file | Grouped |
| --- | ---: | ---: | ---: |
| HTTP/1.1 | 96/96 | 96/96 | 96/96 |
| HTTP/2 | 53/96 | 76/96 | 54/96 |

All 183 completed HTTP/2 files matched the original digest. The other 105
had no published final file when checked. None were reported as successful.
The prototype retained intents for failed transfers in both journal modes.
Those 105 were counted at the end of their individual batches. This sweep
did not run a later full sync to repair them. These incomplete batches do
not support an elapsed-time ranking. Keep HTTP/1.1 as the operational choice
for this workload while the concurrent HTTP/2 issue is investigated.

The lab used Python 3.12.14, SQLite 3.53.1, Hypercorn 0.18.0, HTTPX 0.29.0,
httpcore 1.0.9, h2 4.4.1 and hpack 4.2.0. In the raw samples a blank
`extra_final_files_after_failure` means the first sweep checked only
client-confirmed successes. The follow-up and HTTP/1.1 control checked every
published target.

## Recommendation

Keep the pilot and the normal inventory reconciliation. If a runtime option
is introduced, start with unattended bulk uploads. Commit each available
group before its first network write. Clear only entries matching the exact
confirmed intent and leave an uncertain completion available to the next
process. A failed intent commit should defer the send. A quiet watcher should
never wait for sixteen files to fill a group.

Before enabling it by default, measure a representative NAS or desktop drive,
exercise same-path edits and multiple writers, and define a remote receipt
for metadata-only changes. The status endpoint proves content equality.
It does not establish which writer or causal version produced those bytes.
HTTP/2 stream acknowledgements cannot substitute for that application receipt.

[Run the pilot](../../bench/README.md#measure-upload-journal-recovery-and-cost) · [Raw timing samples](hub-journal-samples.csv)
