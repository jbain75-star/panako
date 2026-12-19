# Modifications

This is a modified copy of [Panako](https://github.com/JorenSix/Panako) by Joren
Six, forked at commit `e4b0e1dbb55e340bc66c90bac0ceb82b2cf84211`. Panako is
licensed under the AGPL-3.0; so is this copy, and the modified source is
published here to satisfy that licence.

Changed by AudioScout, 2026:

- **Opt-in segmented PostgreSQL compaction** (17 December): detect the v2
  schema, read its hash segments in the same snapshot as the old packed
  arrays and write buffer, and delete from both generations. Stage one
  track in a connection-local table before taking the shared writer lock,
  then publish all fingerprints and metadata in one commit. Readers use the
  v2-aware path even before the first segment appears, and non-compact startup
  refuses a database containing segments. Staged clear invalidates Panako cache
  entries without deleting unrelated files in the cache directory.
  [Paired Java lookup results](https://github.com/jbain75-star/AudioScout/blob/devin/1797509310-panako-combined-v2/fingerprint-service/docs/compact-storage-v2.md#paired-java-lookup-benchmark)
  cover 200k/min with packing paused and active, and a 30-minute 76k/min
  folding soak. The final scratch follow-up used a lower fold trigger and
  ran for 30 minutes at each of 76k/min and 200k/min. All 900 paired hit
  digests and row counts matched. Median segment counts in the first and
  last minutes differed by less than 0.4% at both rates, with temporary
  bursts between them. The 76k wide p95 gap narrowed to 5.8%; the
  no-regression gate remains open.

- **Ordered compact lookup merge** (27 November): retrieve the same per-hash
  capped, excluded and deduplicated tuples using `DISTINCT ON` over `UNION ALL`.
  PostgreSQL can merge the ordered branches and stop at the cap instead of
  hashing and sorting their complete union. Both branches remain in one SQL
  snapshot; stored fingerprints, caps and matching behavior are unchanged.
  Exact real-PostgreSQL comparisons cover dense neighbors, duplicate reprints,
  exclusions, unlimited caps, signed IDs and query-chunk multiplicity.

- **Opt-in robust timing recovery** (25 November):
  `PANAKO_ROBUST_ALIGNMENT_MIN_HITS=0` preserves previous matching by default.
  A positive floor enables bounded, deterministic consensus fitting only for
  candidates whose existing timing estimate lacks that support. It proposes
  multiple timing lines, refines them against the whole candidate hit list,
  and requires consistent pitch and independent query times. Existing strong
  fits and the duration, tempo, pitch, and coverage gates remain intact.
  Every recovery fit must pass the same tempo, pitch, filtered-hit, duration
  and coverage gates as the legacy fit before it can win; the legacy result
  stands when none does, so a short repeated-beat burst cannot hide a valid
  match. A zero time tolerance means exact timing agreement, not "disabled".
  Synthetic standalone checks cover noisy offset modes, key-lock tempo and
  pitch shifts, deterministic output, random collisions, and repeated times.

- **Query-local matching cleanup**, based on pinned revision `54d35cf4`:
  lazily cache numeric settings for one query, hoist repeated fingerprint and
  recording-group lookups, use primitive integer comparators, avoid redundant
  mode-counter lookups without changing its HashMap order, and replace the
  coverage histogram with a set because only its cardinality is consumed.
  Storage, hit multiplicity, stable sorting, mode ties and score calculations
  are unchanged. `QueryCleanupTest` and standalone `QueryCleanupCheck` compile
  the working query methods against synthetic storage and compare 486 fixtures
  with the frozen pinned baseline, including ordered results and raw double
  bits. They also cover query-local configuration lifetime and error behavior.
- **A PostgreSQL fingerprint store** (`PanakoStoragePostgres`), selected with
  `PANAKO_STORAGE=PG`. Fingerprints live in a hash-range partitioned table
  rather than in LMDB, so concurrent `store` processes are not serialised
  behind LMDB's single process-wide write transaction, deletion actually
  removes rows, and the index does not have to fit in the page cache. New
  configuration keys: `PANAKO_PG_URL`, `PANAKO_PG_USER`, `PANAKO_PG_PASSWORD`,
  `PANAKO_PG_PARTITIONS`, `PANAKO_PG_BATCH_SIZE`. The url, user and password
  are also read from environment variables of the same name, so a password need
  not be passed on a command line; an environment variable that is set wins
  over the configuration file, since `PANAKO_PG_URL` has a built-in default
  (a database on localhost) that would otherwise silently take precedence.
  Fingerprints are unique per `(hash, resource_id, t, f)` and inserted with `ON
  CONFLICT DO NOTHING`, so storing the same audio again cannot double its
  fingerprints. Opening the store reads the catalog to see what exists and
  only creates what is missing: `CREATE INDEX IF NOT EXISTS` takes a share
  lock on its table before it notices the index is already there, and with
  every `store` and `query` process opening the store while inserts run, that
  check waited behind every batch in flight and every batch behind it waited
  for the check — seconds of stall per partition per process start, which was
  most of what a busy index spent its time on. A query's hashes are answered
  through a lateral join capped at `PANAKO_PG_MAX_HITS_PER_HASH` rows each
  (2000 by default, 0 for no cap): Panako's hash is effectively 32 bits, so an
  index of billions of fingerprints answers an ordinary hash with thousands of
  rows, and thirty seconds of audio came back as ten million hits — six
  seconds in PostgreSQL and as long again on the Java side to sift them — when
  a hash shared by that many recordings barely tells them apart. The cut is
  blind, so a true match loses some score with the noise (about 15% at 2000
  on a clean 30s clip, half at 500); 2000 is where the query got 2–4× faster
  for a loss well inside the matching margin.
- **Opt-in compact PostgreSQL storage** (`PANAKO_PG_COMPACT=TRUE`, default
  false), with the complete AGPL schema and migration functions in
  `sql/compact-storage.sql`. Fingerprints retain all four integer fields.
  Packed arrays share row/index overhead by hash and by resource; the ordinary
  partitioned table remains the concurrent write buffer. Lookups deduplicate
  the two stores before the existing cap, exclude requested resources before
  that cap, and stop reading a common hash after enough eligible hits. Results
  use stable `(hash, resource_id, t, f)` order. This can change the old query's
  unspecified ordering and tie-sensitive match scores without removing stored
  fingerprints. Mutations and compaction coordinate with transaction advisory
  locks; exact deletion, full-resource deletion and clear cover both stores.
  A missing schema or disabled compact flag on a packed database fails closed.
  Legacy LMDB migration requires an ordinary staging database first. Installation
  and offline partition conversion are explicit; production startup never
  converts existing rows. `CompactStorageCheck.java` is a standalone PostgreSQL
  integration check. See `sql/README.md` for operation and validation limits.
- **A `migrate` command** (`be.panako.cli.Migrate`,
  `PanakoStorageMigration`) that copies an existing LMDB store into the
  PostgreSQL one. The fingerprints in LMDB are the full prints of every stored
  file, so they are moved as data rather than extracted from audio again. LMDB
  is only read, one bounded batch per read transaction, so no reader is long
  lived enough to pin its free list while the store stays in use. Each batch
  ends on a hash boundary and commits its rows together with that hash, so an
  interrupted run resumes from it and repeats only the batch that was in
  flight. `--verify` compares the number of audio files, the number of
  fingerprints, all meta-data and a sample of individual fingerprints spread
  over the hash space. `--min-duration=SECONDS` leaves the prints of files
  shorter than that behind - a print of thirty seconds of a six minute record
  only matches while those thirty seconds play - and lists them in
  `panako_migration_short_resource` instead, as the files worth fetching in
  full. A duration of zero is unknown rather than short, so such a file is
  copied. A resume point belongs to one store copied under one threshold: both
  are recorded beside it and a run with either changed refuses to continue and
  asks for `--restart`, since a threshold that moved decides different rows.
  What an earlier run copied and this one leaves behind is removed from
  PostgreSQL, and the list of files worth fetching in full is the current
  selection rather than everything ever left behind. Verification holds the two
  stores to the same number of fingerprints rather than a minimum, so a print of
  something the source no longer holds is a difference.
- **A `serve` command** (`be.panako.cli.Serve`) that answers queries read from
  standard input, keeping the index open between them. `query` is a whole
  process per question — a JVM starts, the index is opened, one file is matched,
  everything is discarded — which for a service answering one clip at a time is
  nearly all of the wait: measured against a live index, about a second of
  matching arrived eleven seconds after it was asked for, and four seconds of
  audio took longer than thirty seconds of audio did, a bill that plainly has
  nothing to do with the audio. This command pays it once. Its conversation is
  line based so it needs no library on either side: it prints `READY` when the
  storage is open, then for each `<id>\t<audio file>` line read from standard
  input prints `BEGIN <id>`, the result rows exactly as `query` prints them, and
  `END <id> ok` or `END <id> error <what went wrong>`; `QUIT` or end of input
  stops it. Identifiers are the caller's and are echoed rather than interpreted.
  One query at a time, in the order asked, since a query is CPU and memory
  hungry and the index is memory mapped — concurrency belongs to the caller,
  which runs several of these. Nothing a query can throw stops the process: a
  file that cannot be read or decoded is reported against its own identifier and
  the next question is answered normally, because a service that dies on one bad
  clip hands back the warm index it exists to keep.
- **Configuration arguments split on the first `=` only** (`be.panako.cli.Panako`),
  so a value containing one — a JDBC url with query parameters — is no longer
  truncated.
- **The `delete` command guard was inverted** (`be.panako.cli.Delete`):
  deletion was skipped exactly when the resource *was* present in the store,
  and attempted when it was not, so nothing was ever deleted.
- **`PanakoStorageKV.processDeleteQueue` read the store queue** instead of the
  delete queue, so queued deletions were dropped.
- `org.postgresql:postgresql` added to the Gradle dependencies.
- **The test dataset is an assumption rather than a requirement**
  (`be.panako.tests.TestData`): every test in the suite needs audio downloaded
  from `panako.be`, and a machine with no route to that host reported five
  failures that say nothing about the engine. A file that cannot be fetched now
  aborts the tests that need it as undecided, so the suite is honest on a
  build machine without the dataset and unchanged on one with it.
- **Optional complete-candidate verification** (`PANAKO_PG_REFINE_CANDIDATES`,
  default off): a bounded compact-index read restores truncated evidence for
  up to eight shortlisted recordings. Separate alignment preserves broad-search
  answers and the existing acceptance gates. See `CANDIDATE_VERIFICATION.md`.
- **Stable sparse-candidate alignment**: canonical timing/pitch order and a
  bounded tempo/offset vote recover complete candidates missed by random pair
  sampling. The existing acceptance gates and broad-search path are retained.
  See `CANDIDATE_VERIFICATION.md` and `ALIGNMENT_LICENSE_REVIEW.md`.
- **Stable audio fingerprint extraction**: exclude JGaborator's optional
  trailing lowpass slot before Panako selects spectral peaks. This keeps
  the bandpass fingerprints independent of an uninitialized center in the
  pinned dependency, without changing that dependency.
