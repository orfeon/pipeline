# Incremental State (Design Document)

Status: **Implemented** for the building blocks of §4 — phase 0 (§4.1, first group) in #315, phase 1
(§4.2 – §4.4) in #317 — and for `system.state` (§3): load, substitution, the commit step,
compare-and-set, run-id idempotence, dry run (phase 2a, #318), the functions for a `next` computed
from `from` and `onEmpty: skip` (phase 2b, #319), the failure-record guard and `commit: false`
(phase 3, #320). What stays a **proposal** — the history objects and the launch overrides among it — is
listed as deferred in §6. The user guide is `server/docs/incremental.md`. §2 describes what the
code allowed before these changes; it was derived by reading the code, and its example config has
not been run end to end.

Scope: incremental batch pipelines — a job that runs on a schedule and processes only the data after
the position the previous successful run reached (the typical case: every hour, read the rows of a
BigQuery table that fall in the time range since the last run and write them to Bigtable). This
document records how such a job can be written with the current modules, where that is fragile, and
what to add so that the config is short and the operation is safe by construction.

Out of scope:
- Streaming pipelines. They keep their position in the runner's checkpoints or in the source
  (a Pub/Sub subscription, a Kafka consumer group); §3.6 gives the reasons this design does not
  stretch to them.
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
    waits: [to_bigtable]            # every sink that has to receive the data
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
   job successful: `commit` fires and that row is never read again. The only way there is a module
   whose `failFast` is `false`, set on the module or inherited from `system.failure.failFast`
   (unset in both places, a module's `failFast` is `true` in batch). Such a module routes the
   records its own steps reject, and it hands an error handler to its IOs as well (`BigtableIO.Write`,
   the BigQuery read), so a mutation the IO gives up on goes the same way: to the pipeline-wide
   handler when `system.failure` has `sinks` and `union: true`, else to the module's failure sinks,
   else to a handler that only logs the record. A fail-fast module hands its IOs no handler
   (`Module.expand`), whatever `system.failure` declares, and the job fails.

   So: no `failFast: false`, on a module of the flow or in `system.failure`.
3. **Writes that tolerate a replay.** The default `timestampType: server` adds a cell version per
   replay, and lets an older overlapping run overwrite newer values. A mutation that accumulates
   (`ADD_TO_CELL`) cannot be used with this pattern.
4. **`commit` waits on every sink that has to receive the data.** A sink left out of `waits` can
   still be writing, or fail, after the position moved, and it never receives that range. A sink
   that registers no output (§2.4-3) cannot be listed at all, so the pattern does not cover a
   pipeline whose destination is one.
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

   Phase 1 (§6, #317) adds that function (§4.2), which removes this limit for a value kept in a
   Cloud Storage object.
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

   Phase 0 (§6, #315) gives a result to the `bigtable`, `datastore` and `firestore` paths and to
   fanned-out sinks, which removes them from this list and makes condition 1 of §2.3 unnecessary.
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
    waits: [to_bigtable]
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
| `state.waits` | Array<String\> | Required. The steps — sinks or actions — whose completion commits the positions. No default: see §3.2. |
| `state.cursors.<name>.initial` | String | The position before any run has committed. |
| `state.cursors.<name>.next` | String | The position this run will commit. An args-style value: a template evaluated once at config load. |

`${state.<name>.from}` is the last committed position (or `initial`), `${state.<name>.until}` the
evaluated `next`. Both are substituted over the config text as `${args.*}` are, so the source sees
two literals. A position read from the store is a value the config does not author, as the content
`utils.storage` reads is, and it is held to the same rules (§4.2): one plain value
(`Config.isPlainArgText`), at most 4096 bytes, refused without being quoted in the error.

The `next` template can read the cursor's own committed position as `from`, next to everything an
args value can read. A position can therefore be computed from the previous one and not only from
the clock: one partition further, the previous number plus one, or the clock capped at a maximum
distance from `from` so that a long outage is caught up in bounded pieces (§3.7).

As implemented (phase 2a, `config/StateConfig`, `config/State`):

- **A cursor has a type**, `state.cursors.<name>.type`: `timestamp` (the default), `date`, `integer`
  or `string`. The order of §3.4 and the empty range of §7-2 need two positions compared, and text
  does not compare as time (`09:00+09:00` is `00:00Z`). The type also holds a position read from
  the store to more than "a plain value". It is used to check and to compare only: the text of a
  position is substituted as written.
- **Args first, then the state.** `store`, `initial` and `next` can use `${args.*}`, which are
  substituted over them as over the rest of the config. An arg cannot read `${state.*}`; one that
  tries is told so when the config is loaded. `next` is evaluated with `from` and the shared
  `utils`: `env` and `utils.storage` reach it through an arg.
- **Only the exact names are placeholders**: `${state.<cursor>.from}` and `${state.<cursor>.until}`
  of a declared cursor. Another field of a declared cursor, or `from` / `until` of a cursor that is
  not declared, is an error at load. Anything else starting with `${state.` is left alone: a
  module's own template may read a record field of that name.
- **Declared by the config that is run.** A config brought in by `system.imports` does not declare
  a state — an import can be shared by several pipelines, which would then share a position — and
  its modules read the positions of the config that imports it.
- **What the author evaluates is checked as what the next run reads.** `initial` and the evaluated
  `next` are held to the rules of a stored position, so a run cannot commit a position the next
  run would refuse.

### 3.2 Lifecycle

1. **Config load.** The process that runs the config reads the store object and remembers its
   generation, evaluates each `next`, generates a run id, and substitutes `${state.*}`. A missing
   object means "no run has committed": `from` is `initial`.
2. **Assembly.** A commit step is appended to the pipeline, gated on the outputs of the steps named
   in `state.waits`. The reference works as the `waits` of a module does: an unknown name, or a step
   that registers no output (§2.4-3), is an assembly error naming it. Steps upstream of the named
   ones are covered through the dependency chain — naming the load-job action that follows a storage
   sink covers the sink.
3. **Commit.** The step writes the store object with each cursor set to its `until`, on the condition
   that the object's generation is still the one read at load.

**What a commit means.** The position records "the data up to here reached the named steps", not
"the job succeeded". A sink that is not named can still be writing when the commit fires; if it
fails afterwards, the job fails with the position already moved, and that sink never receives the
range. That is the intended meaning for a side output (a debug sink, a notification) and a loss for
a destination that was left out by mistake, so three things keep the choice visible:

- `state.waits` is required. There is no default to rely on; waiting on everything is written with
  the reserved name of §4.3.
- Assembly logs, and the dry-run report shows, the sinks and actions the commit does not wait for.
- The user documentation states that a failed job can have moved the position, and that a step
  outside `state.waits` is not guaranteed to have received the range.

The commit has to be a step of the pipeline: on Dataflow the launching process returns right after
submission (`MPipeline.main` waits for the job on direct / prism / spark only), so it cannot be
something the launcher does after the run. The existing `Action` `once` topology (a seed element
gated by `Wait.on`) is what this step needs.

As implemented (phase 2a, `module/StateCommit`, `MPipeline.setStateResult`): the assembly loop
builds the commit as it builds a module, once every name of `state.waits` is in the outputs, and
registers its result — the envelope record of an action (`service: state`, `operation: commit`) —
under the name `system.state`. The name is reserved, in `waits` next to `sinks.*`: a step can wait
on the commit (a marker written once the positions are stored, a notification; it runs over an
empty range too, where the commit completes as `SKIPPED` without storing anything). That was not in
the proposal; it comes with building the commit where every other step is built, and it is what
lets a test read the outcome of a commit. What the commit waits for and does not wait for is told
from the references of the config (`State.coverage`): logged at assembly and shown by a dry run,
with the steps that wait on the commit listed apart. A failed commit always fails the job: the
step takes no `failFast: false`.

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
the kind of source, so the same block serves a Spanner or JDBC increment. A local path is refused
in `state.store`, for the reason given in §4.2: validation and dry run read the store (§3.5), and
the process doing so may be a server evaluating a config it did not author. Optionally each commit
also writes one object under `<store>.history/` (range, job name, commit time) so that an outage can
be reconstructed afterwards.

Not implemented: deferred (§6). The object holds the last commit only — its range, the job and
the time. Object versioning on the bucket keeps the earlier contents of the object, which is most
of what the history objects would give.

As implemented (phase 2a): the store goes through `util/cloud/VersionedObjectStore`, as
`utils.storage` and the storage action's `ifGenerationMatch` do, so tests name the in-process store
(`memory://`) in `state.store` the way the tests of those two do — it reaches nothing outside the
process, which is the reason a local path is refused. The object is at most 65536 bytes, on both
sides: a load refuses positions that would not fit together (each cursor is written twice, as its
position and in `run.from`; 1024 bytes are kept for the job name), and the commit refuses to write
a larger one, so a run cannot store an object the next load would not read. A position
the store holds for a cursor the config does not declare is written back as it was, so removing a
cursor from a config and adding it again does not lose its position. `run.from` and `run.jobName`
are there for the operator; the load reads `version` and `cursors` only, which is what an object
written by hand to move a position needs.

### 3.4 Commit semantics

- **Compare-and-set.** If another run committed between this run's load and its commit, the
  precondition fails and the step fails without retry: the position neither moves back nor skips.
  The rows this run wrote stay written; the next run starts from the position the other run
  committed.
- **Idempotent under bundle retry.** When the precondition fails, the step reads the object: a
  `run.id` equal to its own means an earlier attempt of this same step succeeded, and the step
  reports success.
- **No commit over failure records.** By default the step refuses to commit when a record was routed
  to a failure sink by one of the named steps or by a step upstream of them, which closes condition
  2 of §2.3. Only a module whose `failFast` is `false` routes records, so the guard has nothing to
  count in a pipeline without one. A record such a module's IO routes through the pipeline-wide
  error handler is counted whichever step it came from, until it can be attributed to one (§7-3). An
  opt-out exists for pipelines whose dead letter is replayed by other means.
- **Monotonic.** `until` earlier than `from` fails the load, before anything runs.

As implemented (phase 2a): compare-and-set, the run-id rule and the order check as above. A failed
write is tried again inside the step (three times), since not every runner retries a bundle; an
attempt whose answer was lost is found by the next one as "already committed". The failure message
of an overlap names the job that committed and when. An empty range commits nothing (§7-2).

As implemented (phase 3), the failure-record guard (§7-3 for the wiring): the commit counts, by
step, the records that the steps it covers routed to the failure sinks, and with one or more it
fails — the job fails, the store is not written, the message gives the counts. Failing is the
refusal: a job that succeeded with the position left behind would take the same range on every
run, send the same records to the dead letter each time, and say nothing. `state.onFailures:
commit` is the opt-out; the count is then logged as a warning and written in the result of the
commit (`payload.failures`). The count is a side input of the commit step, so the step waits for
the failure collections as it waits for the results. A step outside the coverage is not counted.

Two limits of the guard. It counts the records and does not wait for the failure sinks to write
them: those are wired when the handler of the pipeline is closed, after every step is built, the
commit included, so making the commit wait for them means changing the order of the assembly.
With `onFailures: commit` a failure sink that fails after the commit therefore leaves its records
in neither place; with `refuse` the job can stop before they are written, and the next run meets
them again. And it sees only what goes through `MErrorHandler`: a module that drops a record in
another way is not counted (known: the fail-fast `bigquery` sink with a Storage Write API method,
which logs the rows BigQuery rejects and goes on).

Against §2.3 this leaves the author with three things. Condition 4 stays, as a declared choice
instead of an omission that goes unnoticed: `state.waits` names every step that has to receive the
data. The other two the framework can neither take away nor check: sinks that tolerate a replay, and
a boundary that late rows do not cross — an ingestion or update time as the boundary column, and
enough lag in `next` (§2.3, late rows).

### 3.5 Overrides, dry run, server launch

- **Backfill and re-run.** `from` and `until` of a cursor can be passed at launch, the way `args.*`
  are, together with a switch that disables the commit (re-processing an old range must not move the
  position).
- **Dry run and validation.** Read-only: the store is read, the report shows the range the run would
  take and the steps the commit waits for and does not wait for, nothing is committed.
- **Server launch.** The server leaves `${state.*}` unresolved in the config it hands to the job, as
  it does for env-derived args (`Config.getLaunchContent`): the job reads the store itself, so the
  generation it commits against is the one it actually read.

As implemented (phase 2a): dry run and server launch as above. The server still loads the config
it launches, to validate it, and so reads the store with its own identity: it needs the read
permissions, and the range it could report is a preview, not the one the job will take. A run on
the server that is not a dry run (`run-pipeline` without `dryRun`) is a real run: it writes to the
sinks and commits.

As implemented (phase 3): of the overrides, the switch only, and in the declaration —
`state.commit: false`. Such a run reads the positions, takes the ranges and stores nothing. The
commit step still exists and completes as `SKIPPED`: a step that waits on `system.state` runs, as
over an empty range. Being a field of the config, it is given at launch the way anything else
is, through an arg (`commit: "${args.commit}"`).

`from` and `until` given at launch are deferred (§6). A past range is processed again through
args, as before: `next: "${args.until}"`, and `store: "${args.statePath}"` naming a scratch object
that holds the lower bound — which `commit: false` leaves as it is. One thing is settled for the
day they are taken up: a run with a range given by hand does not commit, whatever a switch says.
What it would store does not follow from what is stored — the position can go back, or jump over
a range nobody processed — and a caller of a deployed service could do that to a config whose
author did not provide for it. Moving a position stays what it is: writing the store object.

The range is reported: `state` in the answer of a run or a dry run on the server, with `commit`
and `onFailures`; `job.systemState` in the answer of a launch (`job.state` is the state of the
job), marked `preview`; a panel in the result of the Pipeline Builder.

### 3.6 What it deliberately does not do

- **No lock at launch.** A lease taken at launch needs an expiry, and a crashed job leaves a stale
  one that someone has to clear. Compare-and-set at commit is enough for correctness; an overlap
  costs duplicated work, not data.
- **Nothing decided by the run itself.** The state holds what could be computed when the config was
  loaded. A value that exists only after the run — a field of a sink's result records or of an
  action's envelope (a written path, a job id, a count), or the largest value seen in the data — is
  not stored. It is possible later, because the commit is a step of the pipeline and can take inputs
  the way a `collect` action does, but it is a different kind of entry and should be declared apart
  from the cursors: such a value is known at commit only, so the run that produces it cannot use it
  and the next run reads the previous one; it has no order to check; and used as a read boundary it
  is weaker than a load-time `until` (the largest timestamp processed leaves no lag for late rows).
  §3.7 shows how much of this need is met without it.
- **No streaming.** Declaring `system.state` in a streaming pipeline is an assembly error. The
  design does not stretch to it:
  - *When the range is fixed.* `from` and `until` are literals substituted at config load. A
    streaming job outlives any range fixed at its start; advancing it means a source that reads and
    moves its own position while running, the change §4.5 declines.
  - *When the commit fires.* The commit fires once, when the named steps have completed. On an
    unbounded input the global window never closes, so it would never fire; a commit per window
    would need the compare-and-set of §3.4 redone for one job that writes repeatedly.
  - *What "completed" means.* In batch a sink is done when the input is exhausted. In streaming
    there is only "the results of this window are in", late data can still write into a committed
    range, and failed records go to the dead letter by default while the job goes on, which the
    failure-record guard does not survive as designed.

  The need is also smaller. While a streaming job runs, the runner's checkpoints and the source hold
  the position; an external store matters only when a job is replaced by a new one. That is what
  `microBatch.outputCheckpoint` was for (§2.4-5): the source saves its own position after each query
  and reads it at start, with a replay of the last interval on restart. Reconnecting that mode is a
  separate design; if it shares the store object of §3.3, a batch job and a streaming job can hand
  the position to each other.

### 3.7 What a load-time cursor covers

The state holds only what can be computed when the config is loaded. That is enough for a position
the launcher can decide before any data is read, and not for one that only the data or the other
system can tell.

Covered:

| case | how |
|---|---|
| Increment by time over a source that filters on a time column | `next` from the clock. BigQuery, Spanner, the JDBC family, Datastore, Firestore; an HTTP API that takes time parameters (`since` / `until`). The bulk of scheduled increments. |
| One partition per run (daily or hourly paths, partition decorators) | `next` one step after `from`, the position substituted into the path or the table name. `next` must not step past what is complete yet; see §7-7. As implemented (phase 2b): `min(plus(from, 1, 'DAYS'), currentDate('UTC'))` with `onEmpty: skip`. |
| Bounded catch-up after a long outage | `next` as the clock capped at a maximum distance from `from`; the following runs take the rest. As implemented (phase 2b): `min(plus(from, 6, 'HOURS'), currentTimestamp())`. |
| Run numbers and generation names | `next` as `from` plus one. |
| The previous run's output | When the output location is built from the position (a directory or a table per run), `${state.<name>.from}` names what the previous run wrote, without storing anything the run produced: a comparison with the previous snapshot, the changes since the previous run. |
| Several positions in one pipeline | One cursor per source with its own lag; all are committed in one write. |
| A position that moves only when a check passes | The checking action (`failWhen`) is named in `state.waits`. |

Not covered:

| case | why |
|---|---|
| Increment by id or sequence number (`id > last maximum`) | The upper bound is not known at load. The load-time lookup of §4.2 would bring it in. |
| A position issued by the other system: a page or sync token of an API, a log position of change data capture | Known only from a response. |
| Files by arrival on Cloud Storage ("whatever was added since the last run") | The files source reports no modification time for `gs://` objects. Covered only when the name or path carries the time, as partitions above. |
| A position per key, the keys known at run time (per tenant, per table of a wildcard read) | Cursors are declared statically in the config. |
| Values produced by the run (counts, job ids, the largest value processed) | §3.6. |

## 4. Independent building blocks

Each of these is useful without `system.state`, and §3 reuses their implementation.

### 4.1 Completion signals for the sinks worth waiting on

A path of §2.4-3 returns a result collection instead of nothing, so the sink can be the target of
`waits`. Since `state.waits` names its steps (§3.2), a signal is needed only from the sinks an
author has reason to name — the destinations of the data — and not from every sink before the
feature is usable:

- **First**: `bigtable` (always writing through `withWriteResults()`; the parameter stays for
  compatibility and no longer decides whether the step can be waited on), `firestore` with
  `failFast: false` (Beam's dead letter queue reports the failed writes only, so the signal is a
  collection derived from them that holds no record and is complete once the writes are),
  `datastore` with `delete: true` (`DeleteEntity.withResults()` gives the same summary as write
  mode), and fanned-out sinks, which register the union of their instances' results under the
  sink's own name — all or nothing, since a partial union would release a waiter while other
  instances are still writing.
- **Decided sink by sink**: the writes that return only `PDone` (the `pubsub` and `auxia`
  publishes) have no result to forward and need another write path. For `bigquery`
  with the Storage Write API the only result Beam offers is the written rows themselves, a per-row
  cost for what should be a signal — to be measured before it is made the default — and
  `STREAMING_INSERTS` in a batch pipeline has no result at all. `iceberg` and `debug` are side
  cases of the same question.

A sink left without a signal is listed in the user docs as not usable in `waits`, and naming it
stays the assembly error of §3.2.

### 4.2 An args function that reads external state

A function usable in args values only, as `env` is — for example
`utils.storage.read(path[, default])` — evaluated once at config load. The lower bound becomes a
literal, which restores partition pruning and removes the state table:

```yaml
system:
  args:
    statePath: gs://example-bucket/state/events.txt
    from: "${utils.storage.read('${args.statePath}', '2026-01-01T00:00:00Z')}"
    fromGeneration: "${utils.storage.generation('${args.statePath}')}"   # §4.4
    until: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"
actions:
  - name: commit
    module: storage
    waits: [sinks.*]                                  # §4.3
    parameters:
      output: ${args.statePath}
      content: "${args.until}"
      ifGenerationMatch: ${args.fromGeneration}       # §4.4
```

The read runs with the identity of the process that loads the config, so the existing precaution
applies to it: where the server shows or checks a config it did not author (one read back from a
job), it takes the args as written (`Config.declaredArgs`) and evaluates nothing.

As implemented (#317, `config/ArgsStorage`):

- **Args only.** `utils` is a variable shared by every template, so the function is not added to it:
  the args data model carries its own `utils` with `storage` in it, which hides the shared one
  while an arg is evaluated. Anywhere else `utils.storage` does not exist.
- **`gs://` only.** A local path is refused: the loader may be a server evaluating a config it did
  not author, and a file of that machine must not be readable through a config.
- **One plain value.** The content is spliced into the config text, and whoever can write the
  object is not always who wrote the config. It is held to the rule of the other values a config
  does not author (`Config.isPlainArgText`: none of `$ # { } < ' " \`), limited to 4096 bytes, and
  stripped of surrounding white space. A refused content is not quoted in the error.
- **One read per object per load.** Every `read` and `generation` of a path answers from the same
  read, which is what §4.4 needs. A missing object is an error unless a default is given.
- **Resolved by the loader.** The value is frozen into `getContent()` and `getLaunchContent()`: a
  launched job does not read again, so the range the launcher decided is the range the job
  processes. An arg that also depends on `env` follows the rule of env-derived args instead and is
  left to the process that runs the config. An arg passed at launch wins, and the object is then
  not read for it.

The same shape extends to a query: a function that returns one value of a query result, evaluated
at load. It fixes, before anything is read, an upper bound that only the source knows — the current
maximum id — which brings id-based increments within reach of a load-time cursor (§3.7) without
storing anything the run produced. An id allocated before the lookup and committed after it is
skipped, the same loss as a late row. Not part of phase 1; listed with the deferred items.

### 4.3 Waiting on all sinks

A reserved name that stands for every sink of the pipeline, accepted in the `waits` of a module and
in `state.waits`. It is how "all of them" is written where a step is otherwise named one by one, so
a commit or a success marker that is meant to cover everything cannot miss a sink added later. When
one of the sinks registers no output (§2.4-3), the name is an assembly error naming that sink: it
does not quietly wait on fewer.

As implemented (#317): the name is `sinks.*`, in the `waits` of any module (`state.waits` comes
with phase 2). It stands for the sinks of the `sinks` section that are not ignored; the failure
sinks of `system.failure` are not among them. In a sink it stands for every other sink, and a
pipeline with no sink to wait on is an error as well. A fanned-out sink counts once, through the
result phase 0 gave it. The name could not be written before — `waits` has no wildcard, so
`sinks.*` matched no output even with a module called `sinks` — and reserving it breaks no config.
The Pipeline Builder canvas rebuilds `waits` from the drawn connections; it now carries the name in
node data, since losing it in a round trip would leave a commit that waits on nothing.

### 4.4 Conditional write in the storage action

A precondition on the `storage` action (create only, or generation match). Create-only works on its
own. Generation match gives the manual pattern the compare-and-set of §3.4 only once the generation
observed at load reaches the action: `utils.storage.read` of §4.2 returns the content alone, so the
generation of that same read has to be exposed as well.

As implemented (#317): a companion function, `utils.storage.generation(path)`, answers from the
read that `utils.storage.read` used (`0` while the object does not exist), and the action takes it
as `ifGenerationMatch` (`0`: create only), sent as the precondition of the insert request. One
config therefore covers the first run and the following ones (the example of §4.2).

An action firing is executed at least once, and the second execution of a write that went through
finds the object at a generation it did not expect. So when the precondition fails the action
reads the object: holding exactly the content to write, it counts as written and the firing
succeeds without writing; anything else fails the firing without retry, naming both generations.
The cost of that rule is that two writers of the same content are not told apart — harmless for a
position (both runs covered the same range), wrong for a lock, whose content has to hold something
unique to the run. §3.4 reaches the same idempotence with a run id in the object instead.

The condition is supported for `gs://` paths only (`util/cloud/VersionedObjectStore`, which §3.3
is meant to reuse); the action's unconditional write is unchanged.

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
- **Committing after every sink and action, implicitly.** The first version of this proposal: no
  `state.waits`, the commit gated on all control-plane outputs. It keeps "the position moved" equal
  to "the job succeeded", but it lets a side output (a debug sink, a notification) decide whether
  the position moves, it makes the feature unusable until every sink has a completion signal
  (§2.4-3 lists how many do not), and it would be the one step whose place in the flow does not come
  from references. Naming the steps costs the equality; §3.2 says how the cost is kept visible.

## 6. Phases

| phase | content |
|---|---|
| 0 | §4.1, first group: completion signal for bigtable, firestore, the datastore delete and fanned-out sinks, with tests that `waits` resolves on each. The other paths of §2.4-3 are listed in the user docs as not usable in `waits` and decided sink by sink afterwards (bigquery with the Storage Write API after measuring). Implemented in #315. |
| 1 | §4.2 and §4.4 (including how the generation read at load reaches the action), then §4.3: the manual pattern becomes short and gets a literal lower bound. User docs for the pattern. Implemented in #317. |
| 2a | `system.state` on Cloud Storage: load, `next` reading `from`, substitution, the commit step gated on `state.waits`, the list of steps it does not wait for, compare-and-set, run-id idempotence, dry run. With the decisions of §7: cursor types, an empty range that commits nothing, the refusal of jobs split into tasks, the warning on `failFast: false`. Implemented in #318. |
| 2b | Functions for a `next` computed from `from` (date arithmetic, the smaller of two positions), `onEmpty: skip`, and the examples of §3.7 run as tests (§7-2, §7-7). Implemented in #319. |
| 3 | The failure-record guard, `commit: false`, the range in the Pipeline Builder and the launch response. Implemented in #320. |
| deferred | The history objects (§3.3) and the launch overrides (§3.5), taken out of phase 3: neither closes a gap the pattern leaves open, and both can be had by other means for now. Per-source `incremental`; values taken from step outputs and data-derived positions (§3.6); the load-time query lookup (§4.2); polling sources in streaming, with the store object shared (§3.6); a lease at launch; stores other than Cloud Storage. |

## 7. Open questions

The questions as they were asked, each followed by what was decided before phase 2.

1. **Names.** `from` / `until` read well for a time range and less well for an id cursor
   (`previous` / `next`?).

   *Decided: `from` / `until`.* They say that the range is half-open; `next` is already the name of
   the parameter, and `${state.<cursor>.next}` would give the template and what it evaluated to one
   name; the cursors §3.7 covers are mostly time ranges.
2. **An empty range.** When `until` equals `from`, run the pipeline over nothing, or skip it and
   leave the store untouched?

   *Decided: run, and commit nothing* (phase 2a). For a time cursor an empty range is rare and
   harmless, and a store rewritten with the same positions would change generation for no reason,
   refusing the commit of an overlapping run that had something to commit. Skipping matters for a
   cursor substituted into a path (one partition per run): the range is empty but the path still
   names a partition, one that is not complete. That is `onEmpty: skip`, in phase 2b with the
   helpers it depends on (§7-7), built on the existing empty pipeline (`empty: true`) so that every
   runner submits something (a Flex Template launcher that submits no job is expected to be
   reported as a failed launch; to be confirmed in that phase).

   As implemented (phase 2b, `MPipeline.skipsRun` / `applyRun`): `system.state.onEmpty` is `run`
   (the default, the behaviour of phase 2a) or `skip`. With `skip`, a run in which no cursor moved
   gives the pipeline the single trivial transform of `empty: true` and builds no module: nothing
   is read, written or committed, the store keeps its generation, and a job is submitted on every
   runner, so the question of a launcher that submits nothing does not arise (not run on Dataflow
   yet). The decision is taken by the entry points that run a pipeline (`MPipeline.main`, the
   in-process Dataflow launcher, a server run that is not dry), not by `MPipeline.apply`: a dry
   run and the validations assemble every module whatever the ranges are, and report `skipped`.
   The config assembled in place of one that failed (`system.failure.alterConfig`) is held to the
   same rule. Serve mode has no job to submit: it answers the request with `SKIPPED` without
   running a pipeline, as it answers `EMPTY` for an empty config. A config that the state refuses
   anyway is not skipped: with streaming options the assembly runs and refuses it. With several
   cursors a run is skipped only when none moved. A step that waits on `system.state` does not run
   in a skipped run, unlike over an empty range with `onEmpty: run`.
3. **Counting failure records.** The guard of §3.4 needs, at the commit step, the failure collections
   of the named steps and of the steps upstream of them. How that is wired through `MErrorHandler`
   is not designed yet, and neither is the attribution of a record an IO routed through the
   pipeline-wide handler: until it has one, such a record blocks the commit whichever step it came
   from. Only the modules whose `failFast` is `false` are concerned: the handler does not reach the
   IOs of a fail-fast module (§2.3-2).

   *Decided: the wiring stays a question for phase 3.* Phase 2a warns at assembly, naming the steps
   the commit waits for that are declared `failFast: false`: the guard concerns no other step, so
   the warning shows the case without counting anything. It is not an error, which would need an
   opt-out whose meaning the guard of phase 3 would change.

   As implemented (phase 3, `MErrorHandler.tracking` / `recording`, `Module.expand`,
   `MPipeline.setStateResult`): a failure record reaches the failure sinks in one of two ways, and
   both pass through `MErrorHandler` — a module adds a collection of them (`addError`), or hands
   the handler to a Beam IO, which adds its own collection when it expands. In a pipeline that
   declares a state, the handler of the pipeline keeps a list per module, and the handler a
   module expands with notes every collection in the list of that module: its own additions
   directly, those of an IO through a wrapper of Beam's `ErrorHandler` given to the IO in place
   of the handler (the IOs take the interface). So every record is attributed to the module that
   routed it, the pipeline-wide handler included, and the case the proposal feared — a record
   counted whichever step it came from — does not arise. The commit takes the collections of the
   steps of its coverage (a fanned-out sink routes under the names of its instances), maps each
   record to its step name, and counts per name in the global window. A fail-fast module expands
   with the empty handler and notes nothing. The assembly warning of phase 2a is gone; the
   assembly logs the steps that route, and warns only with `onFailures: commit`.
4. **Jobs split into tasks.** Tasks that share a config and args (Cloud Batch, a Cloud Run job with
   several tasks) would each commit, and all but one would fail the precondition. Reject
   `system.state` when the task count is above one, or commit from task 0 only?

   *Decided: reject* (phase 2a; at load from the platform's task count, and by the Cloud Run job
   launcher before it starts a job). Each task loads the config on its own, so each evaluates
   `next` on its own clock and the tasks would not even share a range; and task 0 cannot know that
   the others are done, so its commit would not mean what a commit means.
5. **Overlap policy.** Whether to offer more than "the later commit fails" — for example skipping a
   run when the previous one is known to be alive.

   *Decided: nothing more.* Knowing that a run is alive is the lease §3.6 declines. The failure of
   the later commit names the job that committed, and the user guide points at what the platform
   already gives: Dataflow refuses a job while another of the same name is running.
6. **`waits` per cursor.** One `state.waits` for the whole state keeps the commit a single write. A
   pipeline with two sources feeding two unrelated sinks might want each cursor to wait on its own
   sink; that means one commit per cursor, or one store object per cursor.

   *Decided: one `state.waits`.* Two unrelated flows are two configs. `cursors.<name>.waits` can be
   added later without breaking a config that has none.
7. **Helpers for `next`.** A position computed from `from` (§3.1) needs date arithmetic and a
   comparison with the clock: one step further only when that step is complete, the clock capped at
   a distance from `from`. Whether the template engine expresses these acceptably as it is, or the
   cursor should take them as parameters (a step, a maximum distance, a lag), is not settled, and no
   example of such a `next` has been run. It is tied to question 2: a fixed-step cursor whose next
   step is not complete yet has to leave the position where it is.

   *Decided: functions, not parameters* (phase 2b). The template functions have no way today to add
   to a position given as text nor to take the smaller of two, so of the computed positions only a
   number plus one can be written (`${(from?number + 1)?c}`, tested in phase 2a). Two or three
   functions are added and the examples of §3.7 run as tests; parameters on the cursor would fix a
   shape before any such `next` has run.

   As implemented (phase 2b): `utils.datetime.plus(value, amount, unit)`, `min(a, b)` and
   `max(a, b)`, general template functions (`DateTimeFunctions`), not specific to the state. They
   take a date or a timestamp as ISO 8601 text, or what `currentDate` / `currentTimestamp` return,
   and return text of the kind given (the offset of a timestamp is kept), so the result is a
   position of the cursor's type. A date and a timestamp are not compared, and a timestamp without
   an offset is refused. Nothing was added for integers: the built-ins of the template engine
   cover them. `ConfigStateTest` runs the two examples of §3.7 over successive loads
   (`testOnePartitionPerRun`, `testBoundedCatchUp`).
