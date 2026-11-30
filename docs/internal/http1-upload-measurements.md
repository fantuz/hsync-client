# HTTP/1.1 upload measurements

The November 2026 prototype compared six alternating baseline and prototype batches on warm Linux loopback TLS and virtual ext4. Each batch uploaded 48 files of 4 KiB to the real hub. Journaling and compression were disabled in the throughput comparison. The two changes were measured independently.

| Change | Workers | Median before | Median after |
| --- | ---: | ---: | ---: |
| One transaction for an uploaded file's causal metadata | 1 | 643 ms | 543 ms |
| Same server change | 8 | 491 ms | 432 ms |
| Group multipart preamble and trailer writes | 1 | 642 ms | 642 ms |
| Same client change | 8 | 514 ms | 494 ms |

The server prototype retained the per-path lock, file flush and SQLite `synchronous=FULL`. Reopening 24 test databases verified all 1,152 version hashes, IDs, populated clocks and counter floors. The eight-worker multipart result varied across pairs. A 4 KiB multipart request took four TLS send calls after grouping the metadata, down from 16.

A file changed once during its first five-second observation became eligible after 10 seconds instead of 11. An untouched new file took five seconds, a close-triggered file 0.30 seconds, and an old settled file proceeded immediately. Reusing directory walk results removed 1,281 redundant listings in a tree of 1,024 directories plus the root. The median marker sweep fell from 41.5 to 19.6 ms. The independent inventory scan took 296 ms.

## Cost of the recovery journal

A storage-only pilot measured two FULL/WAL commits per group over five rounds of 512 files. Per-file commits cost 1.92 ms per file versus 0.128 ms per file for groups of 16. A separate HTTP/1.1 sweep with sixteen concurrent 1 MiB uploads verified all 288 files across journal-off, per-file and grouped modes. Storage latency varies by device. [Original pilot and raw samples](https://github.com/fantuz/hsync-client/blob/5f15b0395981a33590f783b6d383998f91e60be6/docs/internal/hub-journal-pilot.md)

The shipped journal uses the normal sync planner, source integrity checks and the existing hub upload-status endpoint. The timings above describe the prototypes. The client PR and companion server PR record the verification for their respective implementations. [Client PR](https://github.com/fantuz/hsync-client/pull/2) · [Server PR](https://github.com/fantuz/hsync-server/pull/4)
