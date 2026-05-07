# Kdoc

A document processing pipeline written in Go. The API accepts PDF uploads, stores jobs and documents in SQLite, and enqueues work to Redis Streams. A separate worker binary dequeues messages, extracts PDF text, and stores results.

## Architecture

```
POST /upload ──► SQLite (jobs + documents) ──► Redis Stream ──► Worker
                                                                    │
GET /job/{id} ◄── SQLite                                    acquire lock (SET NX)
                                                                    │
POST /dlq/replay ◄── Redis DLQ ◄── Worker (on failure)     extractText()
                                                                    │
                                                            SQLite (result) + ack
```

**Components**

| Package | Role |
|---------|------|
| `main.go` | HTTP API — upload, job status, DLQ replay, `/metrics` |
| `cmd/worker/` | Worker — dequeue, lock, extract, retry, reap, trim, reconcile |
| `cmd/loadtest/` | Load test tool — concurrent multi-device uploads with latency summary |
| `models/` | SQLite CRUD for jobs and documents |
| `queue/` | Redis Streams — enqueue, dequeue, ack, processing lock, DLQ, admission control |
| `db/` | SQLite open with WAL mode, PRAGMAs, and schema migrations |
| `metrics/` | Prometheus metrics with cardinality-capped counter |

---

## Running

```bash
# API server (default :8080)
go run .

# Worker
go run ./cmd/worker/

# With env overrides
DB_PATH=./kdoc.db REDIS_ADDR=localhost:6379 go run .
RECONCILE_STALE_THRESHOLD=10m MAX_PARSE_CONCURRENCY=4 go run ./cmd/worker/
```

### Docker Compose

```bash
# Start API + worker + Redis
docker compose up --build

# Scale workers
docker compose up --build --scale worker=3
```

The compose file mounts two named volumes: `kdoc-data` (uploads) and `kdoc-db` (SQLite file), shared between the API and worker containers.

---

## Environment Variables

| Variable | Binary | Default | Description |
|----------|--------|---------|-------------|
| `DB_PATH` | api, worker | `./kdoc.db` | SQLite database path |
| `REDIS_ADDR` | api, worker | `localhost:6379` | Redis address |
| `RECONCILE_STALE_THRESHOLD` | worker | `15m` | Age before a stuck doc is re-enqueued |
| `MAX_PARSE_CONCURRENCY` | worker | `runtime.NumCPU()` | Max goroutines parsing PDFs simultaneously |
| `METRICS_ADDR` | worker | `:9100` | Prometheus metrics listen address (worker) |

---

## Load Testing

```bash
go run ./cmd/loadtest --pdf-dir /path/to/pdfs --devices 10 --docs 200
```

Each simulated device respects `MaxActiveJobsPerDevice` (5 concurrent jobs). Uploads retry with exponential backoff on HTTP 429. A latency summary (P50/P95/P99/Max) is printed when all jobs finish.

Flags: `--api` (default `http://localhost:8080`), `--poll-ms` (default `2000`), `--timeout` (default `10m`).

---

## Test Suite

### Running tests

```bash
# All tests
go test ./...

# With race detector (recommended)
go test -race ./...

# Verbose output
go test -v ./...

# Benchmarks
go test -bench=. -benchmem ./...

# Coverage report
go test -coverprofile=cover.out ./... && go tool cover -html=cover.out
```

### Coverage

| Package | Coverage |
|---------|----------|
| `kdoc/metrics` | 100% |
| `kdoc/models` | 92.3% |
| `kdoc/queue` | 82.1% |
| `kdoc/db` | 73.3% |
| `kdoc` (API) | 64.7% |
| `kdoc/cmd/worker` | 46.5% |

> Worker and API coverage is lower due to long-running goroutine loops (`startReaper`, `startTrimmer`, `startReconciler`, `main`) which require real clock time and are excluded from unit tests by design.

---

### Test results

All **108 tests** pass. `go test -race ./...` reports zero data races.

#### `kdoc` — API handlers (`api_test.go`)

| Test | What it verifies |
|------|-----------------|
| `TestUploadHandler_Success` | 202 response, job created in DB |
| `TestUploadHandler_MethodNotAllowed` | GET rejected with 405 |
| `TestUploadHandler_MissingDeviceID` | Missing header → 400 |
| `TestUploadHandler_DeviceID_TooLong` | >128 chars → 400 |
| `TestUploadHandler_DeviceID_BadChars` | Special chars in device ID → 400 |
| `TestUploadHandler_MissingFile` | No file field in form → 400 |
| `TestUploadHandler_NotPDF` | Non-PDF content → 415 |
| `TestUploadHandler_FileTooLarge` | >50 MB body → 400 |
| `TestUploadHandler_AdmissionControl_Limit` | 6th job from same device → 429 |
| `TestUploadHandler_ResponseJSON_ContainsUUID` | job_id is a valid UUID |
| `TestSaveUpload_ValidPDF` | Returns path under upload dir |
| `TestSaveUpload_NotPDF` | Returns errNotPDF |
| `TestSaveUpload_FilenameHasTimestampPrefix` | Path has timestamp prefix |
| `TestJobStatusHandler_NotFound` | Unknown job → 404 |
| `TestJobStatusHandler_Found` | Returns job + documents array |
| `TestJobStatusHandler_CountsCorrect` | total_docs / completed_docs math |
| `TestDLQReplayHandler_Empty` | Empty DLQ → empty replayed/skipped |
| `TestDLQReplayHandler_ReplaysSome` | Known doc re-enqueued |
| `TestDLQReplayHandler_LimitParam` | Respects ?limit= query param |
| `TestDLQReplayHandler_SkipsUnknownDocID` | No 5xx on missing DB row |

#### `kdoc/cmd/worker` — Worker logic (`worker_test.go`)

| Test | What it verifies |
|------|-----------------|
| `TestExtractText_ValidPDF` | Returns non-empty text |
| `TestExtractText_MultiPagePDF` | Concatenates multiple pages |
| `TestExtractText_CorruptedFile` | Returns error |
| `TestExtractText_NonPDFFile` | Returns error |
| `TestExtractText_MissingFile` | Returns error on missing path |
| `TestEnvDuration_Valid` | Parses "15m" → 15×time.Minute |
| `TestEnvDuration_Invalid` | Returns default on bad value |
| `TestEnvDuration_Missing` | Returns default when unset |
| `TestEnvInt_Valid` | Parses "8" → 8 |
| `TestEnvInt_Invalid` | Returns default on bad value |
| `TestEnvInt_Missing` | Returns default when unset |
| `TestConsumerName` | Format: `worker-{host}-{pid}` |
| `TestValidate_DocNotFound` | Returns (nil, 0, false) |
| `TestValidate_DocAlreadyDone` | Acks message, returns false |
| `TestValidate_DocAlreadyFailed` | Acks message, returns false |
| `TestValidate_HappyPath` | Returns doc, attempts=1, true |
| `TestValidate_ExceedsMaxAttempts` | Doc marked failed, sent to DLQ |
| `TestProcess_HappyPath` | extract → result stored → acked |
| `TestProcess_IdempotencyDone` | Done doc acked, status unchanged |
| `TestProcess_IdempotencyFailed` | Failed doc acked, status unchanged |
| `TestProcess_ExceedsMaxAttempts` | Doc marked failed, DLQ entry written |
| `TestAdvanceJob_NoPendingDocs` | No-op when no pending docs |
| `TestAdvanceJob_EnqueuesNextPending` | Claims and enqueues exactly one doc |
| `TestAbandonDoc_SendsToDLQ` | Status=failed, DLQ entry with reason |
| `TestReconcileOnce_NoStuckDocs` | No-op on empty DB |
| `TestReconcileOnce_ReEnqueuesStuckDocs` | Old queued doc re-enqueued |
| `TestReconcileOnce_AdaptiveBatch` | Recovers multiple stuck docs |

#### `kdoc/db` — Schema and migrations (`db_test.go`)

| Test | What it verifies |
|------|-----------------|
| `TestOpen_CreatesJobsTable` | `jobs` table exists after Open |
| `TestOpen_CreatesDocumentsTable` | `documents` table exists after Open |
| `TestOpen_Idempotent` | Open twice on same file → no error |
| `TestOpen_WALMode` | `PRAGMA journal_mode` returns `wal` |
| `TestOpen_InMemory` | `:memory:` DSN works |
| `TestOpen_DocumentsTableHasAllColumns` | All 10 columns present |
| `TestOpen_MigrationsIdempotent` | Open 3× on same file → no panic |

#### `kdoc/metrics` — LimitedCounterVec (`metrics_test.go`)

| Test | What it verifies |
|------|-----------------|
| `TestLimitedCounterVec_BelowCap` | N < max → all get own bucket |
| `TestLimitedCounterVec_AtCap` | N == max → no overflow bucket |
| `TestLimitedCounterVec_AboveCap` | N > max → new IDs go to `_overflow` |
| `TestLimitedCounterVec_SameDeviceDoesNotOverflow` | Repeat ID → no overflow |
| `TestLimitedCounterVec_OverflowBucketName` | Overflow bucket key verified |
| `TestLimitedCounterVec_ConcurrentSafety` | 500 goroutines, no race |
| `TestLimitedCounterVec_ExactlyAtCapThenNewDevice` | seen map never grows past cap |

#### `kdoc/models` — SQLite models (`job_test.go`, `document_test.go`)

| Test | What it verifies |
|------|-----------------|
| `TestCreateJob` | Row inserted, fields correct |
| `TestCreateJob_DuplicateID` | Duplicate PK → error |
| `TestGetJob_Found` | Returns correct row |
| `TestGetJob_NotFound` | Returns sql.ErrNoRows |
| `TestUpdateJobStatus_AllTransitions` | All 4 status values (table-driven) |
| `TestUpdateJobStatus_UnknownID` | No error on missing ID |
| `TestUpdateJobStatus_UpdatesTimestamp` | updated_at advances |
| `TestCreateDocument` | Row inserted, fields correct |
| `TestCreateDocument_MissingJob` | FK violation → error |
| `TestGetDocument_NotFound` | Returns sql.ErrNoRows |
| `TestGetDocumentsByJobID_Empty` | Returns empty slice, no error |
| `TestGetDocumentsByJobID_Multiple` | Returns all docs for job |
| `TestCountsByJobID_AllPending` | total=N, completed=0 |
| `TestCountsByJobID_Mixed` | Partial completion counted |
| `TestFinaliseJob_NotAllComplete` | Returns (false, nil) |
| `TestFinaliseJob_AllDone_NoFailures` | Job → done, returns (true, nil) |
| `TestFinaliseJob_AllDone_WithFailures` | Job → failed, returns (true, nil) |
| `TestFinaliseJob_AlreadyTerminal` | Second call → (false, nil) |
| `TestClaimNextPending_NoPending` | Returns (nil, nil) |
| `TestClaimNextPending_ClaimsOldest` | Claims by created_at ASC |
| `TestClaimNextPending_Concurrent` | 5 goroutines race; each doc claimed exactly once |
| `TestIncrementAttempts` | Returns incremented value |
| `TestIncrementEnqueueAttempts` | Returns incremented value |
| `TestUpdateDocumentResult` | Sets result, status → done |
| `TestUpdateDocumentStatus_AllStatuses` | All 4 statuses (table-driven) |
| `TestResetAttempts` | Zeroes counters, clears enqueued_at |
| `TestMarkEnqueued` | Sets enqueued_at to non-nil |
| `TestCountStuckDocs_None` | No docs → 0 |
| `TestCountStuckDocs_EnqueuedAtNull` | Docs without enqueued_at excluded |
| `TestCountStuckDocs_WithinThreshold` | Recent docs → 0 |
| `TestCountStuckDocs_PastThreshold` | Old docs → correct count |
| `TestStuckDocs_Limit` | Returns at most N docs |
| `TestStuckDocs_OrderedByEnqueuedAt` | Oldest first |

#### `kdoc/queue` — Redis Streams (`queue_test.go`)

| Test | What it verifies |
|------|-----------------|
| `TestInit_CreatesGroup` | Consumer group created |
| `TestInit_Idempotent` | Second Init → no error |
| `TestEnqueue_Success` | XLEN == 1 after enqueue |
| `TestEnqueue_MessageHasDocID` | Entry contains doc_id field |
| `TestDequeue_NewMessage` | Returns matching doc_id |
| `TestDequeue_PendingFirst` | Crash recovery: same msg re-delivered |
| `TestDequeue_Timeout` | Empty stream → nil slice, no error |
| `TestAck_Success` | PEL count drops to 0 after ack |
| `TestTryAcquireJobSlot_First` | Returns true, counter → 1 |
| `TestTryAcquireJobSlot_AtLimit` | 5th → true, 6th → false |
| `TestTryAcquireJobSlot_TTLSetOnFirst` | TTL set on first acquire |
| `TestTryAcquireJobSlot_Rollback` | Counter unchanged on rejection |
| `TestReleaseJobSlot_Decrements` | Counter 2 → 1 |
| `TestReleaseJobSlot_DeletesAtZero` | Key deleted when counter reaches 0 |
| `TestSendToDLQ_AddsEntry` | DLQ entry with correct fields |
| `TestReadDLQ_OldestFirst` | Entries in insertion order |
| `TestReadDLQ_Limit` | Returns at most N entries |
| `TestReadDLQ_Empty` | Empty DLQ → empty slice |
| `TestReap_ClaimsStuckMessages` | Messages past StuckTimeout reclaimed |
| `TestTrim_RemovesOldEntries` | Old entries removed, new ones kept |
| `TestTrimDLQ_RemovesOldEntries` | Same for DLQ |

---

### Benchmarks

Run on Apple M-series, in-memory SQLite and miniredis:

| Benchmark | ops/s | ns/op | B/op | allocs/op |
|-----------|-------|-------|------|-----------|
| `BenchmarkExtractText` | ~33,000 | 30,201 | 63,256 | 367 |
| `BenchmarkEnqueue` | ~46,000 | 21,948 | 1,912 | 56 |
| `BenchmarkCreateJob` | ~94,000 | 10,631 | 1,944 | 62 |
| `BenchmarkGetJob` | ~195,000 | 5,134 | 1,616 | 50 |
| `BenchmarkClaimNextPending` | ~970 | 1,032,856 | 2,368 | 64 |

> `BenchmarkClaimNextPending` is slower by design: it uses `UPDATE…RETURNING` with a subquery for atomic single-winner semantics under concurrent workers.

---

## Capacity & Saturation Benchmarks

Measured on Docker (10 CPU host, 7.75 GiB RAM) with `MAX_PARSE_CONCURRENCY=4` and real PDF uploads cycling through 3 test files. All runs used 600 simulated devices.

### Text-extraction throughput (current parser)

| Docs | Elapsed | Throughput | Avg queue-to-done latency | Stream backlog at end |
|------|---------|------------|--------------------------|----------------------|
| 600 | 1s | 752 docs/s | — | 0 |
| 3,000 | 4s | 693 docs/s | 0.65s | 0 |
| 10,000 | 23s | 436 docs/s | 0.91s | 0 |
| 30,000 | 2m 11s | 229 docs/s | 1.92s | 205 undelivered |

**Saturation point: ~10,000–30,000 docs per run** at this concurrency level. At 30k the stream consumer lag becomes non-zero and avg latency nearly triples, indicating the worker can no longer drain as fast as uploads arrive. The bottleneck is SQLite write serialization (`MaxOpenConns=1`) under sustained load — not CPU.

### Theoretical OCR ceiling

With a 5s-per-doc OCR workload at `MAX_PARSE_CONCURRENCY=4`:

```
max sustained throughput = 4 slots / 5s = 0.8 docs/s
```

At that rate the queue accumulates faster than it drains for any burst above ~50 docs/min. Mitigations: raise `MAX_PARSE_CONCURRENCY`, scale worker replicas (`docker compose up --scale worker=N`), or tune `StuckTimeout` / `processingLockTTL` above worst-case OCR duration.

### Key metrics to watch

```bash
# Live metrics during a load test
watch -n2 'curl -s http://localhost:9100/metrics | grep -E "queue_length|stream_consumer_lag|stream_pel_size|docs_processed_total"'

# Worker CPU via Docker
docker stats kdoc-worker-1 --format "CPU: {{.CPUPerc}}  MEM: {{.MemUsage}}"
```

Signal that CPU is the real bottleneck (not SQLite): `stream_consumer_lag` grows while worker CPU is pegged at `MAX_PARSE_CONCURRENCY × 100%`.

---

## Observability

### Prometheus metrics

The API exposes metrics at `GET /metrics` (port 8080). The worker exposes its own metrics at `METRICS_ADDR` (default `:9100`).

| Metric | Type | Description |
|--------|------|-------------|
| `docs_processed_total` | Counter | Documents successfully extracted |
| `dlq_entries_total` | Counter | Documents permanently failed to DLQ |
| `docs_failed_by_device_total` | CounterVec | Failures by `device_id` (capped at 1000 distinct values; overflow → `_overflow`) |
| `doc_processing_latency_seconds` | Histogram | End-to-end upload → done latency |
| `doc_queue_time_seconds` | Histogram | Redis enqueue → done latency (worker throughput) |
| `reconciler_stuck_duration_seconds` | Histogram | How long a doc was stuck before the reconciler recovered it |
| `queue_length` | Gauge | Redis XLEN (upper bound on retained entries) |
| `queue_lag_seconds` | Gauge | Age of the oldest pending/queued document in SQLite |
| `stream_consumer_lag` | Gauge | Undelivered messages in the consumer group (Redis 7.0+) |
| `stream_pel_size` | Gauge | Delivered-but-unacked messages (PEL size) |
| `worker_parse_concurrency` | Gauge | `MAX_PARSE_CONCURRENCY` for this process |

### Prometheus alerts (`deploy/prometheus/alerts.yml`)

| Alert | Condition | Severity |
|-------|-----------|----------|
| `QueueLagHigh` | `queue_lag_seconds > 300` for 2m | warning |
| `QueueLagGrowing` | `delta(queue_lag_seconds[5m]) > 60` for 5m | warning |
| `PELStuck` | `stream_pel_size > sum(worker_parse_concurrency) * 30` for 2m | warning |
| `QueueLagRecovering` | lag dropping > 60s/5m while lag > 30s | info |

---

---

## Future Plans

### OCR Support

The current parser (`github.com/ledongthuc/pdf`) only extracts text from PDFs that have an embedded text layer — digitally created documents like Word exports or reports. It returns an empty result for scanned documents (images of pages) without error.

**Planned: OCR fallback for image-only PDFs**

The worker's `extractText` function will be extended to detect when the text layer is empty and fall back to OCR via [Tesseract](https://github.com/otiai10/gosseract) (local) or a cloud API (Google Document AI, AWS Textract). The rest of the pipeline — Redis stream, admission control, DLQ, reconciler, job status API — requires no changes.

**Documents that will be unlocked:**
- Scanned PDFs (receipts, contracts, letters photographed or faxed)
- Image-only PDFs with no text layer
- Mixed PDFs (some pages text, some scanned)

**Tuning required before enabling OCR:**

| Parameter | Current | Recommended for OCR |
|-----------|---------|---------------------|
| `StuckTimeout` | 2 min | 10–15 min |
| `processingLockTTL` | 5 min | 15–20 min |
| `MAX_PARSE_CONCURRENCY` | 4 | Tune to CPU cores available for Tesseract |
| `RECONCILE_STALE_THRESHOLD` | 15 min | 30 min |

`StuckTimeout` is the critical one — it must exceed worst-case OCR duration (a 100-page scan can take 5–10 min) or the reaper will reclaim the message mid-processing, wasting CPU re-doing the same OCR on a second worker.

---

### Production bugs found through tests

Three bugs in production code were caught and fixed while writing the test suite:

1. **WAL mode not applied** — `_journal_mode=WAL` in the DSN is silently ignored by `modernc.org/sqlite`. Fixed by adding an explicit `PRAGMA journal_mode=WAL` call in `db.Open`. Caught by `TestOpen_WALMode`.

2. **Foreign key constraints not enforced** — SQLite `REFERENCES` clauses are decorative without `PRAGMA foreign_keys=ON`. Inserts with invalid foreign keys silently succeeded. Fixed by adding `PRAGMA foreign_keys=ON` in `db.Open`. Caught by `TestCreateDocument_MissingJob`.

3. **UTC time inconsistency** — `modernc.org/sqlite` serialises `time.Time` using Go's `time.String()` format (includes timezone offset, e.g. `+0530 IST`), while `CURRENT_TIMESTAMP` stores plain UTC. String comparisons between the two formats gave wrong results on non-UTC systems, causing `StuckDocs` to miss or misidentify stuck documents. Fixed by using `time.Now().UTC()` consistently in all `MarkEnqueued`, `ClaimNextPending`, `CountStuckDocs`, and `StuckDocs` calls. Caught by `TestCountStuckDocs_PastThreshold`.
