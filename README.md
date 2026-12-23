# mirror-clone

An all-in-one mirror utility.

For more information about our mirror service, refer to
[https://github.com/sjtug/mirror-docker-unified/wiki](https://github.com/sjtug/mirror-docker-unified/wiki)
For legacy version, refer to legacy branch.

mirror-clone is originally built for setting up a mirror repo on SJTU S3 service, and now being made
into an all-in-one mirror tool. The most notable feature of mirror-clone is to synchronize files from
Rsync endpoint to S3.

## Design

https://github.com/sjtug/mirror-clone/issues/14

mirror-clone revolves around abstractions like source, target, snapshot, and transfer.
By assembling them, we can get a task that transfers one repo to another.

## Quick Start

```
RUST_LOG=info ./mirror-clone --progress --target-type s3 --s3-prefix homebrew-bottles --s3-buffer-path /srv/disk1/mirror-clone-cache homebrew
RUST_LOG=info ./mirror-clone --progress --target-type s3 --s3-prefix crates.io/crates --s3-buffer-path /srv/disk1/mirror-clone-cache crates-io
RUST_LOG=info ./mirror-clone --progress --target-type file --file-base-path ~/mirror-clone/crates.io --file-buffer-path ~/Work/intel_temp crates-io
```

When running on server, we recommend using `RUST_LOG=info` flag and remove `--progress` flag.

For more usage, refer to our [infra wiki](https://github.com/sjtug/mirror-docker-unified/wiki/Bootstrap-mirror-from-SJTUG).

## Implementation

### Transfer

* Simple Diff Transfer, compares filename and transfer what's missing in target.

### Snapshot

Refer to source code for more information.

### Source

Refer to source code for more information.
### Target

* mirror-intel, sends HEAD request to [mirror-intel](https://github.com/sjtug/mirror-intel) endpoint, so as to fill the mirror-intel cache.
* S3
* File system

## Commands

Use `./mirror-clone --help` to view current commands and their meaning.

## Transfer behavior

Create the buffer directory before running a sync and keep it outside the
mirrored tree. Downloads use temporary files; retries can reuse a partial
file **within the current transfer**, not across process restarts.

* The HTTP client uses adaptive HTTP/2 flow control. Downloads allow 60 seconds
  to receive headers and 60 seconds between chunks. Four consecutive failures
  across URL resolution and download attempts stop a download. Expiring SAS
  URLs are refreshed before reuse, even on a restart from byte zero. Forward
  progress and URL refreshes after a 401/403 on resume share a separate budget
  of 64. A resume needs a known length, byte-range support and an `If-Range`
  validator (strong ETag or Last-Modified). A full response replaces the
  partial file; inconsistent ranges never get appended.
* Homebrew requests gzip for the formula API, also accepts plain JSON and
  retries transient failures up to three attempts (60 seconds for headers,
  180 seconds for the body). Bottle checksums are still verified.
* Incremental S3 snapshots issue a `HeadObject` per distinct key, with at most
  64 concurrent requests. Grant `s3:GetObject` and `s3:ListBucket`: without
  listing permission a missing key may return 403, which is an error, not a
  cache miss. Full scans and prefix deletions still use listing. Use
  `--s3-scan-metadata` to compare stored `clone-last-modified` values. Large
  PUT attempts use the size-based deadline instead of the short metadata
  read timeout. The backend handles retries without nested SDK retries.
* Generated directory pages no longer include a generation time. Metadata
  snapshots can skip an unchanged page when its size and single-part MD5
  ETag match. Targets without a comparable digest still get fresh pages.
  This is a change detector, not a substitute for archive verification.

### Objects that disappear or fail verification

Flathub selects `appstream2` rather than legacy `appstream`. A download
returning 404 or 410 is skipped with a warning only for Flathub static deltas
and delta indexes, or Dart Pub `packages/<name>/versions/*.tar.gz` archives.
Missing required Flathub objects still fail the transfer.

`dart-pub --max-checksum-mismatch-skips N` controls how many archives may be
omitted in a run after **two identical SHA-256 mismatches** (default `5`).
Use `--max-checksum-mismatch-skips 0` for strict failure on the first mismatch.
No mismatched bytes are written. A verified second download can be used; a
failed recheck, a different digest, or exceeding the budget fails the run
before deletion and state updates. Other sources retain strict verification.

Allowed skips do not block normal deletions or advancing the Dart watermark.
A skipped archive can therefore be missing until another update or a full
reconciliation. Check warnings and run `dart-pub --force-full` with the usual
options to revisit missing archives after upstream recovers.

## Future Works

* More pipes. For example, snapshot cache pipe, etc.
* More sources.
* More transfers.
