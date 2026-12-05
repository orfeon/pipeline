# Incremental State (Design Document)

Status: **Proposal** — nothing in §3–§4 is implemented. §2 describes what the current code allows; it
was derived by reading the code, and its example config has not been run end to end.

Scope: incremental batch pipelines — a job that runs on a schedule and processes only the data after
the position the previous successful run reached (the typical case: every hour, read the rows of a
BigQuery table that fall in the time range since the last run and write them to Bigtable). This
document records how such a job can be written with the current modules, where that is fragile, and
what to add so that the config is short and the operation is safe by construction.

Out of scope:
- Streaming pipelines. They keep their position in the runner's checkpoints or in the source
  (a Pub/Sub subscription, a Kafka consumer group).
- Exactly-once delivery to sinks. A range is processed again after a failed run, so sinks must
  tolerate a replay (§2.3). This design makes the *position* exactly-once, not the writes.
- Orchestration across pipelines (one job's position gating another job).

---

## 1. Problem

An incremental job needs four things:

| # | requirement |
|---|---|
| R1 | **No gaps.** Every row is processed by some successful run. |
| R2 | **The position moves only after the data is written.** A run that fails anywhere leaves the position where it was. |
| R3 | **Unattended catch-up.** After a failed or skipped run the next one covers the missed range without anyone passing a date. |
| R4 | **Safe under retries and overlap.** A retried bundle, a retried task or two runs alive at the same time do not lose data and do not move the position backwards. |

The framework has no notion of a position today. `system.args` can compute "now" at launch, so a
fixed window (`now - 1h .. now`) is easy to write, but it meets none of R1–R4: a failed run leaves a
hole and a late run leaves a gap or an overlap.

## 2. What the current code allows

### 2.1 The pattern

R1–R4 can be met with existing modules when the source is BigQuery, by keeping the position in a
BigQuery table:

1. **Upper bound** — an arg evaluated once when the config is loaded. The source and the commit step
   both use that one value.
2. **Lower bound** — read inside the source query, as a subquery on the state table. Args cannot read
   external state (§2.4), so the previous position can only be read while the pipeline runs.
3. **Commit** — a `bigquery` action that `waits` on the sink and appends the upper bound to the state
   table.

```yaml
system:
  args:
    pipelineId: events_to_bigtable
    initialFrom: "2026-01-01T00:00:00Z"        # used by the first run only
    # evaluated once at config load: five minutes ago, truncated to the minute
    until: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"

sources:
  - name: increment
    module: bigquery
    parameters:
      query: |-
        SELECT e.*
        FROM `myproject.mydataset.events` AS e
        WHERE e.updated_at >= (
                SELECT COALESCE(MAX(until), TIMESTAMP('${args.initialFrom}'))
                FROM `myproject.ops.watermarks`
                WHERE pipeline = '${args.pipelineId}')
          AND e.updated_at < TIMESTAMP('${args.until}')

sinks:
  - name: to_bigtable
    module: bigtable
    inputs: [increment]
    parameters:
      projectId: myproject
      instanceId: myinstance
      tableId: mytable
      rowKey: "${user_id}"
      withWriteResults: true        # required, see 2.3
      timestampType: field          # a replay overwrites the same cell
      timestampField: updated_at
      columns:
        - family: d

actions:
  - name: commit
    module: bigquery
    operation: jobs.query
    waits: [to_bigtable]            # every sink of the pipeline
    retry: { maxAttempts: 3 }
    parameters:
      query: |-
        INSERT INTO `myproject.ops.watermarks` (pipeline, until, committed_at)
        VALUES ('${args.pipelineId}', TIMESTAMP('${args.until}'), CURRENT_TIMESTAMP())
```

The state table (`pipeline STRING, until TIMESTAMP, committed_at TIMESTAMP`) has to exist before the
first launch: the source dry-runs its query at assembly to get the schema.

### 2.2 Why it holds

| event | outcome |
|---|---|
| The job fails while reading or writing | `commit` never fires. The next run reads from the same lower bound up to its own `until` (R2, R3). |
| The writes succeed, `commit` fails | Same as above; the range is written again, onto the same cells. |
| The bundle of `commit` is retried | The action's job id is derived from the job name, the step name and the effective parameters, so the retry adopts the first job: one INSERT. |
| The next run starts while the previous one is still alive | Both read from the same lower bound, so the ranges overlap; nothing is skipped. The reader takes `MAX(until)`, so a late commit of the older run does not move the position back (R4). |
| No row in the range | The sink's result collection is empty but complete; `commit` fires and the position advances. |

The state table is append-only on purpose: an INSERT does not conflict with a concurrent INSERT, a
duplicate row is harmless under `MAX`, and the table doubles as a run history.

Passing `args.until` at launch caps the pending range: a backfill taken in pieces, or a run that has
to stop at a known instant. It does not re-process a range that is already committed. The lower bound
is always the committed `MAX(until)`, so an `until` at or before it selects no row, the job succeeds
and `commit` appends a stale row (harmless under `MAX`, but nothing was read again). Re-processing a
committed range needs the lower bound overridden as well: an arg in place of the subquery for that
launch, or the newer rows removed from the state table.

### 2.3 Conditions the author has to meet

Each of these is easy to miss and none is checked for the author:

1. **`withWriteResults: true` on the bigtable sink.** With the default `false` the sink registers no
   output, so `waits: [to_bigtable]` cannot be resolved and assembly fails with
   `No input for modules: commit`.
2. **A failed record has to fail the job.** A record that goes to the dead letter instead leaves the
   job successful: `commit` fires and that row is never read again. There are two ways there, and
   leaving `failFast` unset closes only the first:
   - a module with `failFast: false`, set on the module or inherited from `system.failure.failFast`
     (unset, a module's `failFast` is `true` in batch);
   - the pipeline-wide error handler, attached to the IOs themselves (`BigtableIO.Write`, the
     BigQuery read) whenever `system.failure` has `sinks` and `union: true` and
     `system.failure.failFast` is not explicitly `true` — an unset value counts as `false` there. A
     mutation the IO gives up on is then routed to the dead letter although every module is fail-fast.

   So: `system.failure.failFast: true`, or no unioned failure sinks, and no module with
   `failFast: false`.
3. **Writes that tolerate a replay.** The default `timestampType: server` adds a cell version per
   replay, and lets an older overlapping run overwrite newer values. A mutation that accumulates
   (`ADD_TO_CELL`) cannot be used with this pattern.
4. **`commit` waits on every sink.** A sink left out of `waits` can still be writing, or fail, after
   the position moved. A sink that registers no output (§2.4-3) cannot be listed at all, so the
   pattern does not cover a pipeline that has one.
5. **The upper bound comes from an arg.** `CURRENT_TIMESTAMP()` in the two queries gives the range
   read and the value committed two different instants.

Two properties of BigQuery also need attention:

- **Scan volume.** BigQuery documents that a filter comparing against a subquery is not a constant
  expression and does not prune partitions, so the query above may scan the whole table every hour.
  A constant floor next to it (`e.updated_at >= TIMESTAMP_SUB(TIMESTAMP('${args.until}'), INTERVAL 72
  HOUR)`) restores pruning, but then an outage longer than the floor silently drops rows unless a
  guard fails the job when the position is older than the floor. To be measured with a dry run
  (`totalBytesProcessed`) on a partitioned table.
- **Late rows.** A row whose timestamp is before `until` but which arrives after the query ran is
  never read. The boundary column should be an ingestion or update time rather than an event time;
  the five-minute lag in `until`, or a lower bound moved back by a few minutes, absorbs the rest.

### 2.4 Limits found in the code

1. **Args cannot read external state.** The functions available in an args value cover time, strings,
   the `env` allow-list and secrets; none reads a storage object or a query result. This is why the
   lower bound is a subquery and not a literal, with the scan-volume consequence above, and why the
   pattern is tied to a source that can join its own state table.
2. **Sources do not wait at run time.** `Source.create` receives the `waits` collections and the
   assembly loop orders the modules by them, but no module under `module/source` applies them
   (`getWaits()` is used by sinks, transforms and `Action` only). A step that fixes the range first
   and a source that reads after it cannot be sequenced.
3. **Not every sink can be waited on.** A sink that returns no result collection registers no
   output, and many paths do:
   - always: `pubsub`, `auxia`, `iceberg`, `debug`;
   - by parameter: `bigtable` with `withWriteResults: false` (the default), `datastore` with
     `delete: true`, `firestore` with `failFast: false`, and `bigquery` whenever it produces no
     result — `outputResult: false` (the default for `STORAGE_WRITE_API` and
     `STORAGE_API_AT_LEAST_ONCE`), or `STREAMING_INSERTS` in a batch pipeline;
   - by shape: a sink fanned out over a wildcard input with `${input.*}` in its parameters. The
     per-input instances are applied and their results dropped, so the sink registers nothing
     whatever its module.

   The other sinks (`spanner`, `storage`, `files`, `jdbc`, `postgres`, `http`, `grpc`, `tasks`,
   `localH2`) always register a result, as does `bigquery` with batch load jobs and `outputResult`
   left at its default.
4. **No lock.** Nothing prevents two runs of the same config from being alive together. The pattern
   survives it; the work is done twice.
5. **The `microBatch` checkpoint is not this.** The bigquery source declares and documents
   `mode: microBatch` with `microBatch.outputCheckpoint`, but the mode is not connected in the
   current code: `BigQuerySource.expand` handles `batch` and `view` only, and nothing calls the
   micro-batch implementation. As written it is also a streaming mode whose checkpoint is saved on
   the source side after a query, not after the sinks succeeded.

## 3. Proposal: `system.state`

Make the position a first-class part of the config. The author declares a cursor; the framework
reads it, substitutes it, and commits it.

### 3.1 Configuration

```yaml
system:
  state:
    store: gs://example-bucket/state/events-to-bigtable.json
    cursors:
      window:
        initial: "2026-01-01T00:00:00Z"
        next: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"

sources:
  - name: increment
    module: bigquery
    parameters:
      query: |-
        SELECT * FROM `myproject.mydataset.events`
        WHERE updated_at >= TIMESTAMP('${state.window.from}')
          AND updated_at <  TIMESTAMP('${state.window.until}')

sinks:
  - name: to_bigtable
    module: bigtable
    inputs: [increment]
    parameters:
      projectId: myproject
      instanceId: myinstance
      tableId: mytable
      rowKey: "${user_id}"
      timestampType: field
      timestampField: updated_at
      columns:
        - family: d
```

| parameter | type | description |
|---|---|---|
| `state.store` | String | Where the committed positions are kept. One object per pipeline. |
| `state.cursors.<name>.initial` | String | The position before any run has committed. |
| `state.cursors.<name>.next` | String | The position this run will commit. An args-style value: a template evaluated once at config load. |

`${state.<name>.from}` is the last committed position (or `initial`), `${state.<name>.until}` the
evaluated `next`. Both are substituted over the config text as `${args.*}` are, so the source sees
two literals.

### 3.2 Lifecycle

1. **Config load.** The process that runs the config reads the store object and remembers its
   generation, evaluates each `next`, generates a run id, and substitutes `${state.*}`. A missing
   object means "no run has committed": `from` is `initial`.
2. **Assembly.** A commit step is appended to the pipeline, gated on the output of every sink and
   every action — the control-plane outputs. Nothing has to be listed in `waits`. A sink that
   registers no output is an assembly error naming the sink (§4.1 removes the cases it can; a sink
   left without a signal stays unsupported under `system.state`).
3. **Commit.** The step writes the store object with each cursor set to its `until`, on the condition
   that the object's generation is still the one read at load.

The commit has to be a step of the pipeline: on Dataflow the launching process returns right after
submission (`MPipeline.main` waits for the job on direct / prism / spark only), so it cannot be
something the launcher does after the run. The existing `Action` `once` topology (a seed element
gated by `Wait.on`) is what this step needs.

### 3.3 Store

A small JSON object:

```json
{
  "version": 1,
  "cursors": { "window": "2026-12-05T02:55:00Z" },
  "run": { "id": "…", "jobName": "…", "from": { "window": "2026-12-05T01:55:00Z" }, "committedAt": "…" }
}
```

Cloud Storage first: it has the generation precondition the commit needs, and it does not depend on
the kind of source, so the same block serves a Spanner or JDBC increment. A local path is supported
for tests. Optionally each commit also writes one object under `<store>.history/` (range, job name,
commit time) so that an outage can be reconstructed afterwards.

### 3.4 Commit semantics

- **Compare-and-set.** If another run committed between this run's load and its commit, the
  precondition fails and the step fails without retry: the position neither moves back nor skips.
  The rows this run wrote stay written; the next run starts from the position the other run
  committed.
- **Idempotent under bundle retry.** When the precondition fails, the step reads the object: a
  `run.id` equal to its own means an earlier attempt of this same step succeeded, and the step
  reports success.
- **No commit over failure records.** By default the step refuses to commit when any record was
  routed to a failure sink during the run — by a module, or by an IO through the pipeline-wide error
  handler — which closes condition 2 of §2.3. An opt-out exists for pipelines whose dead letter is
  replayed by other means.
- **Monotonic.** `until` earlier than `from` fails the load, before anything runs.

Against §2.3 this leaves the author with two things, and the framework can neither take them away nor
check them: sinks that tolerate a replay, and a boundary that late rows do not cross — an ingestion
or update time as the boundary column, and enough lag in `next` (§2.3, late rows).

### 3.5 Overrides, dry run, server launch

- **Backfill and re-run.** `from` and `until` of a cursor can be passed at launch, the way `args.*`
  are, together with a switch that disables the commit (re-processing an old range must not move the
  position).
- **Dry run and validation.** Read-only: the store is read, the report shows the range the run would
  take, nothing is committed.
- **Server launch.** The server leaves `${state.*}` unresolved in the config it hands to the job, as
  it does for env-derived args (`Config.getLaunchContent`): the job reads the store itself, so the
  generation it commits against is the one it actually read.

### 3.6 What it deliberately does not do

- **No lock at launch.** A lease taken at launch needs an expiry, and a crashed job leaves a stale
  one that someone has to clear. Compare-and-set at commit is enough for correctness; an overlap
  costs duplicated work, not data.
- **No data-derived position.** The position is what `next` evaluated to, not the largest value seen
  in the data. A data-derived cursor (the maximum of a column over the rows processed) needs an
  aggregate in the pipeline and a different commit input; it can be added as another kind of cursor
  later.
- **No streaming.** Declaring `system.state` in a streaming pipeline is an assembly error.

## 4. Independent building blocks

Each of these is useful without `system.state`, and §3 reuses their implementation.

### 4.1 Every sink emits a completion signal

The paths of §2.4-3 return a result collection instead of nothing, so any sink can be the target of
`waits`. For the bigtable sink this means always writing through `withWriteResults()`; the parameter
stays for compatibility and no longer decides whether the step can be waited on. A fanned-out sink
registers the union of its instances' results.

Not every path is as direct. Where the Beam write itself returns only `PDone` (the pubsub and auxia
publishes, the datastore delete) there is no result to forward, and the signal needs another write
path; these are settled sink by sink in phase 0. A sink that ends up without a signal is documented
as such and stays the assembly error of §3.2.

### 4.2 An args function that reads external state

A function usable in args values only, as `env` is — for example
`utils.storage.read(path[, default])` — evaluated once at config load. The lower bound becomes a
literal, which restores partition pruning and removes the state table:

```yaml
system:
  args:
    from: "${utils.storage.read('gs://example-bucket/state/events.txt', '2026-01-01T00:00:00Z')}"
    until: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"
actions:
  - name: commit
    module: storage
    waits: [to_bigtable]
    parameters:
      output: gs://example-bucket/state/events.txt
      content: "${args.until}"
```

The read runs with the identity of the process that loads the config, so the existing precaution
applies to it: where the server shows or checks a config it did not author (one read back from a
job), it takes the args as written (`Config.declaredArgs`) and evaluates nothing.

### 4.3 Waiting on all sinks

A reserved name in `waits` that stands for every sink of the pipeline, so a commit or a success
marker cannot miss one when a sink is added later.

### 4.4 Conditional write in the storage action

A precondition on the `storage` action (create only, or generation match). Create-only works on its
own. Generation match gives the manual pattern the compare-and-set of §3.4 only once the generation
observed at load reaches the action: `utils.storage.read` of §4.2 returns the content alone, so the
generation of that same read has to be exposed as well (a companion function or a second arg filled
by the read). How is part of phase 1; until then the claim is limited to create-only.

### 4.5 Not proposed: sources that wait at run time

A BigQuery read is a root transform of the pipeline; gating it on another step means replacing the
read with one driven by an input element. That is a large change for one use, and with the position
resolved at load (§3.2, §4.2) nothing needs it.

## 5. Alternatives considered

- **A per-source `incremental` parameter** (`incremental: { field: updated_at }`, the source builds
  the predicate). The shortest config, but every source module needs its own implementation and the
  predicate is hidden from the author. Better as a layer over `system.state` once that exists.
- **BigQuery as the store.** Convenient when the source is BigQuery (§2.1), but it has no
  compare-and-set as cheap as a generation precondition and ties the feature to one service.
- **The `microBatch` checkpoint.** See §2.4-5.
- **Committing from the launcher after the run.** Not possible on Dataflow (§3.2).

## 6. Phases

| phase | content |
|---|---|
| 0 | §4.1: completion signal for every sink path of §2.4-3 — bigtable, firestore, bigquery, debug and fanned-out sinks first, the `PDone`-only writes (pubsub, auxia, datastore delete) and iceberg decided sink by sink — with tests that `waits` resolves on each, and the sinks left without a signal listed in the user docs. |
| 1 | §4.2 and §4.4 (including how the generation read at load reaches the action), then §4.3: the manual pattern becomes short and gets a literal lower bound. User docs for the pattern. |
| 2 | `system.state` on Cloud Storage: load, substitution, the appended commit step, compare-and-set, run-id idempotence, dry run. |
| 3 | The failure-record guard, the history objects, launch overrides, the range in the Pipeline Builder and the MCP launch response. |
| deferred | Per-source `incremental`, data-derived cursors, a lease at launch, stores other than Cloud Storage. |

## 7. Open questions

1. **Names.** `from` / `until` read well for a time range and less well for an id cursor
   (`previous` / `next`?).
2. **An empty range.** When `until` equals `from`, run the pipeline over nothing, or skip it and
   leave the store untouched?
3. **Counting failure records.** The guard of §3.4 needs the failure collections of every module at
   the commit step; how that is wired through `MErrorHandler` when failures are unioned into one
   pipeline-wide sink is not designed yet.
4. **Jobs split into tasks.** Tasks that share a config and args (Cloud Batch, a Cloud Run job with
   several tasks) would each commit, and all but one would fail the precondition. Reject
   `system.state` when the task count is above one, or commit from task 0 only?
5. **Overlap policy.** Whether to offer more than "the later commit fails" — for example skipping a
   run when the previous one is known to be alive.
