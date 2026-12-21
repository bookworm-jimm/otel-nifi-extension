# NiFi byte-budget flow control: final design summary

Design summary. This branch is a local experiment that implements it in the integration test source set (processors and controller service in `src/itProcessor`, flow and sample data in `src/integrationTest`).

## Goal
Limit how many bytes of source files are in flight in a NiFi cluster, so memory is not exhausted and GC does not become a problem. The flow lists an S3 bucket, fetches each file, splits it into records with the stock `SplitAvro`, processes each record, and writes it to an external system. Admission is by the size of the original file, not the size of the records. One failing record must not stop the other records of its file.

## Approach in one paragraph
Two byte budgets live in Redis (a second connection pool, its own database number). A `file` budget limits files that are admitted but not yet split. A `record` budget limits files whose records are being processed. Both are 1 GiB. A file moves from the first budget to the second in one atomic Redis step just before the split. Each record gives back its share of the file's bytes when it reaches a final outcome. Redis is a hard dependency: every Redis call fails closed.

## Admission rule
`remaining = limit - inflight`. Admit while remaining is positive. A charge may push it negative. At zero or below, admit nothing. Consequences:
- A file larger than the limit is admitted when inflight is below the limit, then holds the gate shut until it is released. No special case is needed and FIFO cannot starve it.
- Overshoot is bounded by one file per budget.
- Redis stores `inflight` only. The limits are NiFi configuration.

## Flow
```mermaid
flowchart TD
  A[ListS3] --> B[AcquireByteBudget: file gate]
  B --> C[FetchS3]
  C -->|failure / not found| R1[ReleaseByteBudget: file]
  R1 --> DL[dead letter / log]
  C -->|success| D[DeleteS3Object]
  D -->|success / failure| H[HandoffByteBudget]
  H --> S[SplitAvro]
  S -->|failure| R2[ReleaseByteBudget: batch]
  R2 --> DL
  S -->|original| Z{fragment.count = 0?}
  Z -->|yes| R2
  Z -->|no| T[auto-terminate]
  S -->|split| P[NameRecord]
  P --> CV[ConvertRecord: Avro to JSON]
  CV --> JT[JoltTransformJSON: add multiplied_number]
  JT --> W[write to external system]
  W -->|success| R3[ReleaseByteBudget: record]
  CV -->|failure| R3
  JT -->|failure| R3
  W -->|failure| R3
  R3 --> DL2[end / dead letter]
```

1. **File gate** (`AcquireByteBudget`, primary node only). Charges the file budget with `s3.length`. If the budget has no room, the FlowFile stays at the head of its FIFO queue and the processor yields.
2. **FetchS3, then DeleteS3Object.** Only admitted files are fetched. Once the file is in NiFi it is deleted from the bucket. ListS3 lists the whole bucket every run, so without the delete its cost grows with every file that went through. The delete failing does not stop the file: its failure goes to the handoff as well.
3. **Handoff** (`HandoffByteBudget`). One Redis script checks the record budget. If it has room, in the same step it releases the file charge and charges `ceil(file bytes x multiplier)` to the record budget, as one batch for the file. If it has no room, nothing changes, and the file stays charged to the file budget and waits.
4. **SplitAvro.** Children inherit the file's `budget.*` attributes and get `fragment.count`.
5. **Per-record processing and the write.** In the test flow (`byte-budget` in `Flows.java`): `ConvertRecord` (`AvroReader` to `JsonRecordSetWriter`) converts each record to JSON, then `JoltTransformJSON` (Modify - Overwrite) adds `multiplied_number`, the record's `number_to_multiply` times 7. Both send failures to `ReleaseByteBudget(record)`. The record bytes are released only after these steps and the write. The test flow's write is `PutFile` to `/tmp/byte-budget/out` (dead letters to `/tmp/byte-budget/dead`) in the NiFi container; after the release, `DeleteFile` removes each written file again, so a long run does not fill the disk.
6. **Release** (`ReleaseByteBudget`). Each record returns `ceil(total / fragment.count)` bytes to the record budget. The credit is capped at what the batch still holds.

## Components
| Component | Role |
|---|---|
| `ByteBudgetService` (controller service) | Holds the Redis connection pool, runs the Lua scripts, and carries the settings below. |
| `AcquireByteBudget` | File gate. Sets `budget.file.id` and `budget.file.bytes`. |
| `HandoffByteBudget` | Atomic file-to-record swap and record gate. Sets `budget.record.id` and `budget.record.total`. |
| `ReleaseByteBudget` | Mode `file`, `record` (one record's share) or `batch` (whole batch). |
| `RouteOnAttribute` (stock) | Detects zero-record files with `${fragment.count:equals(0)}`. |
| `SplitAvro`, `FetchS3`, `DeleteS3Object`, `ListS3` (stock) | Unchanged. ListS3 runs every 15 seconds. |

### Settings (NiFi, not Redis)
`file.limit.bytes` = 1 GiB, `record.limit.bytes` = 1 GiB, `record.bytes.multiplier` = 1.0, `lease.ttl` = 2 h. Bind the first three to parameters in one Parameter Context. NiFi cannot edit a service property while the service is enabled. When you change a parameter value, NiFi stops and restarts the components that use it, so expect a short pause. Queues and the Redis ledger are untouched.

The multiplier scales the file size into the record charge. Raise it for compressed Avro, which expands in memory. A change applies to files handed off afterward. Batches already in flight keep the total they were charged, so the counter cannot go out of balance.

### Redis data (all keys share the hash tag `{budget}`)
- File budget: `inflight` counter and a sorted set of leases (`id|bytes`, scored by expiry).
- Record budget: `inflight` counter, a sorted set of batch expiries, and a hash of the bytes each batch still holds.
- Time comes from Redis `TIME`, so nodes with different clocks agree. Needs Redis 5+.
- Every operation is one Lua script, so each is atomic across nodes.

## Failure handling
| Situation | What happens |
|---|---|
| Budget has no room at a gate | Roll back (no penalty) and yield. The FlowFile stays at the head of its queue. No retry relationship. |
| Redis unreachable, anywhere | Every processor rolls back and yields. Nothing is dropped or routed on. Everything resumes when Redis returns. Accepted because the rest of the system needs Redis too. |
| FetchS3 fails or the object is missing | `ReleaseByteBudget(file)` first, then dead letter. The record budget was never charged. |
| DeleteS3Object fails | The data is already in NiFi, so the file carries on to the handoff. The object stays in the bucket (the processor logs the error) and ListS3 does not list it again, because it tracks timestamps. |
| `SplitAvro` fails (corrupt Avro) | `ReleaseByteBudget(batch)` drops the whole record charge, then dead letter. |
| File has no records | `original` arrives with `fragment.count` = 0. The route drops the batch. |
| One record fails on any path | `ReleaseByteBudget(record)` runs first, then the dead letter. Other records of the file are unaffected. The batch is gone when the last record releases. |
| Dead-letter sink fails | Budget is already released, so it cannot hold budget. |
| A record ends without a release | Its share stays held until the 2 hour TTL, then the next handoff credits it back. Alert on any expiry. |
| A file or batch outlives the TTL | It is credited early. The budget then admits more than intended, which is a memory risk and not a correctness failure. The expired amount is logged. |
| Release repeated, or arrives after expiry | No double credit. The script ignores a missing batch or lease and caps the credit. |

Rules that keep failure paths from blocking:
- Release comes first on every failure path, before any dead letter or alert step.
- Disable back pressure (threshold 0) or set it very high on failure-path connections. A full failure queue would stop upstream processors.
- Every relationship in the per-record section reaches a release before it ends, or is auto-terminated after one.

## Properties
- **No deadlock.** Files waiting at the handoff hold file budget. Records that already hold record budget finish and release without needing any file budget, so the record budget always drains.
- **Atomic swap.** No client sees the file charge gone without the record charge present, and a refusal changes nothing. The charge exists before any child does, so a fast child cannot release before it.
- **Cluster.** The file gate runs on the primary node only, giving one queue and one head, so true global FIFO. After it, the connection can be load balanced to spread fetches. The handoff runs on each node, so FIFO there is per node. Redis scripts keep the budgets right across nodes.
- **Redis failover.** Replication is asynchronous, so recent writes can be lost. The TTL repairs any drift.

## Observability
Per budget, read from Redis (`GET inflight`, `ZCARD` leases, `HLEN` batches) and sent through the metrics path the deployment already uses:
- inflight bytes, and remaining (it can be negative)
- lease or batch count
- refusals at the file gate and at the handoff
- expired leases and freed bytes
- Redis errors at each processor

Alert on any expiry and on any Redis error. Queue depth in front of each gate shows waiting work. To tune the multiplier, compare the record inflight value with observed heap use over a few busy hours.

## Verification plan (not run)
- Confirm on your NiFi version that `SplitAvro` children carry the `budget.*` attributes and that the original carries `fragment.count`. If not, add `UpdateAttribute` after the split.
- Budget arithmetic, with limit 100 MB and ten 30 MB files: four are admitted (inflight 0, 30, 60, 90 are below 100), then inflight is 120, remaining is -20, and the rest wait.
- Record budget: files of 60 MB each. The first two go through, the third waits at the handoff until records of earlier files release.
- Share maths: a file split into 7 children releases 7 shares of `ceil(total / 7)`, capped so the batch ends at exactly 0. Also with Output Size 3.
- Failure cases: zero-record file, corrupt Avro, FetchS3 failure, a record failing on each failure path, dead-letter sink down.
- Redis outage: stop Redis, check that gates, handoff and releases roll back and yield with no FlowFile lost. Restart Redis and check that work resumes.
- Batch expiry with a 1 minute TTL.
- Concurrency: many concurrent handoffs and releases leave both inflight values at 0 and no leases left. Two nodes racing at remaining of 1 byte admit exactly one.
- Parameter changes (multiplier and limits) while work is in flight.

## Assumptions and open items
- Cluster possible. Redis is standalone or Sentinel (Redis Cluster has no database numbers).
- The record budget is in original-file bytes times a multiplier. Charging each child's real size after the split is the alternative to revisit later. It needs one more gate and cannot be atomic with the file release.
- Items marked as inference in the v4 plan need checking on your versions: the Redis connection from the pool exposes scripting, the ListS3 attribute names (`s3.length`, `s3.etag`), `SplitAvro` attribute behaviour, and NiFi's restart behaviour on a parameter change.
