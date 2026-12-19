# Incremental batch: resume from where the last run ended

A job that runs on a schedule and processes only what arrived since the last run that succeeded: each run
reads from the position the previous one committed, and moves the position only after its own writes are
complete. A run that fails leaves the position where it was, so the next run takes the same range again.

There are two ways to write it:

- [`system.state`](#the-config): declare the position in the config. The framework reads it, puts it in the
  config, and commits it. This is the short way and the one to start with.
- [By hand, with the building blocks](#by-hand-with-the-building-blocks) the first is made of — an args
  function that reads a Cloud Storage object, `waits: [sinks.*]`, and a conditional write. For a case
  `system.state` does not cover.

Either way the position lives in one small object in Cloud Storage. There is no state table to create.

## The config

Every hour, the rows of a BigQuery table updated since the last run are written to Bigtable:

```yaml
system:
  state:
    store: gs://example-bucket/state/events_to_bigtable.json
    waits: [to_bigtable]              # the steps whose completion commits the position
    cursors:
      window:
        # the position before any run has committed
        initial: "2026-01-01T00:00:00Z"
        # the position this run commits: five minutes ago, truncated to the minute
        next: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"

sources:
  - name: increment
    module: bigquery
    parameters:
      query: |-
        SELECT *
        FROM `myproject.mydataset.events`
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
      timestampType: field          # a replayed range overwrites the same cells
      timestampField: updated_at
      columns:
        - family: d
```

- `${state.window.from}` is the position the last run committed (`initial` while there is none),
  `${state.window.until}` is `next` as this run evaluated it. Both are fixed once, when the config is loaded,
  and put in the config as text: the query sees two literals, and a partitioned table is pruned as with any
  constant.
- There is no commit to write. A step is added to the pipeline that stores `until` as the new position once
  the steps named in `state.waits` have completed.
- The parameters are listed in [system.state](system.md#state).

## What a run does

1. **When the config is loaded**, the store object is read, once. Each cursor gets its range, and the run
   gets an id. Nothing is written.
2. **When the pipeline is assembled**, the commit is added as a step that waits on the steps named in
   `state.waits`. The log lists what the commit waits for and which sinks and actions it does not.
3. **When those steps have completed**, the commit writes the store object with every cursor at its `until`,
   on the condition that the object is still what the load read.

## What happens when

| event | outcome |
|---|---|
| The job fails before the named steps have completed | The commit does not fire. The next run reads the same `from` and takes the range again, up to its own `until`. |
| The named steps complete and the commit fails | The same: the range is written again by the next run. |
| The commit is executed twice (a retried bundle or request) | The second execution finds the object holding this run's id and succeeds without writing. |
| Two runs overlap (the next one starts while the previous one is still running) | Both were loaded from the same position, so both write their range. The one that commits first moves the position; the commit of the other is refused, because the object is no longer what it read, and that job fails with a message naming the job that committed. The position is never moved back, and the next run starts from it. |
| Someone edits or deletes the object while a run is in progress | The commit of that run is refused, as above. |
| `next` evaluates to the position already committed (an empty range) | The run takes the empty range and the commit writes nothing. With [`onEmpty: skip`](#a-position-computed-from-the-one-before) the run does nothing at all. |
| `next` evaluates to a position before the committed one | The config is refused when it is loaded: nothing runs. |
| A step the commit covers sends a record to the failure sinks (`failFast: false`) | The commit refuses and the job fails: the position stays, and the next run takes the range again. With `onFailures: commit` the position moves on. See [records sent to the failure sinks](#records-sent-to-the-failure-sinks). |
| The state says `commit: false` | The run takes the ranges the positions give and stores nothing: the object is left as it is. |

Nothing is skipped in any of these, and a range can be written more than once. That is the contract:
**at least once, in order of commit**. It is not a lock: overlapping runs do their work twice. On Dataflow,
a fixed job name keeps two runs from overlapping at all, as a job is refused while another of the same name
is running.

## What the commit covers

The position records "the data up to here reached the steps named in `state.waits`", **not** "the job
succeeded". Steps upstream of the named ones are covered through them: naming the action that loads the
files a storage sink wrote covers that sink.

A sink or an action that is not named, and is not upstream of a named one, can still be writing when the
commit fires. If it fails afterwards, the job fails with the position already moved, and that step never
receives the range. That is what you want for a side output (a debug sink, a notification) and a loss for
a destination left out by mistake, so:

- `state.waits` has no default. Write `waits: [sinks.*]` to wait on every sink of the pipeline.
- Every assembly logs the steps the commit does not wait for, and a dry run reports them
  (`the commit does NOT wait for: …`; `state.notWaited` in the answer of the server).
- A name that cannot be waited on is refused when the pipeline is assembled, as in the `waits` of a module:
  a name that is no step of the pipeline, or a sink that registers no result (see
  [which sinks can be waited on](README.md#waiting-on-a-sink-waits)).

### Records sent to the failure sinks

A module declared `failFast: false` does not fail the job on a record it cannot process: it sends the
record to the failure sinks and goes on. For a position that is a loss, since the run that moves the
position is the only one that reads the record. So the commit counts the records that the steps it covers
(the named ones and those upstream of them) sent to the failure sinks, and when there is one it
**refuses**: the job fails with the number of records per step, the position stays, and the next run takes
the range again.

```
system.state: the positions were not committed. 3 records were routed to the failure sinks by the steps
the commit covers (parse: 1, to_bigtable: 2): ...
```

What the other steps wrote stays written.

- A step that is not covered is not counted: its failure records do not hold the position back.
- A fail-fast module (the default in batch) sends nothing there: it fails the job itself.
- **The commit counts the records, and does not wait for the failure sinks to write them.** When it
  refuses, the job can stop before they have: the count in the message says how many records there were,
  and the next run meets them again.
- **`onFailures: commit`** stores the positions although records were sent to the failure sinks. It is for
  a pipeline whose dead letter is replayed by other means; the count is then logged as a warning and written
  in the result of the commit (`payload.failures`). Since the commit does not wait for the failure sinks, a
  failure sink that fails after the positions moved leaves its records in neither place: the job fails, and
  `payload.failures` of the commit and the log are what is left of them. Give such a pipeline failure sinks
  that are at least as dependable as its destinations.
- **Only what a module sends to the failure sinks is counted.** A module that drops a record in another way
  is not seen. One case is known: a fail-fast `bigquery` sink with a Storage Write API method does not fail
  the job on a row BigQuery rejects. It logs the row (`Failed to write record`) and goes on, and the
  position moves on over it.

```yaml
system:
  state:
    store: gs://example-bucket/state/events.json
    waits: [to_bigtable]
    onFailures: commit
```

### A step after the commit

The commit is itself a step, named `system.state`. Another step can wait on it — a marker written once the
position is stored, a notification. It runs when the commit has completed, which includes a run over an empty
range, where the commit stores nothing (`SKIPPED`); it does not run when the commit fails, nor in a run that
[`onEmpty: skip`](#a-position-computed-from-the-one-before) skips, where no step is built:

```yaml
actions:
  - name: committed_marker
    module: storage
    waits: [system.state]
    parameters:
      output: gs://example-bucket/export/_COMMITTED
      content: "${state.window.until}"
```

Its result is the record an action emits (`service: state`, `operation: commit`, `state`: `DONE`, or
`SKIPPED` when no cursor moved, and a `payload` with the store, its generation and the ranges). In the
Pipeline Builder, the canvas keeps `system.state` in the `waits` of a step; written in the `inputs` of an
action, to read that record, it is dropped by a canvas edit — edit such a config in the Config view.

## Cursors

A cursor is one position. Most pipelines have one; a pipeline that reads two sources with different lags
declares two, and both are committed in one write.

- **`type`** says what the positions are: `timestamp` (the default), `date`, `integer` or `string`. It is how
  "before" is decided, and a position read from the store that is not of that type is refused. The text of a
  position is used as it is written: `2026-01-01T09:00:00+09:00` stays that text.
- **`next` can read the position before it**, as `${from}`, next to the `utils` functions. A run number:

  ```yaml
  cursors:
    batch:
      type: integer
      initial: 0
      next: "${(from?number + 1)?c}"
  ```

- **`next` and `store` can use args** (`${args.<name>}`): args are resolved first. The other way round does
  not exist: an arg cannot read `${state.*}`.
- **A cursor added later** starts from its `initial`. A position the store holds for a cursor the config no
  longer declares is kept as it is.

### A position computed from the one before

`utils.datetime.plus(value, amount, unit)` shifts a date or a timestamp, and `utils.datetime.min(a, b)` /
`max(a, b)` take the earlier or the later of two ([template functions](module/common/template.md)). They
return text of the kind they were given, so the result is a position.

**A bounded catch-up.** The clock, but at most six hours from the committed position: after a long outage
the runs take the backlog in pieces instead of one run taking all of it.

```yaml
cursors:
  window:
    initial: "2026-01-01T00:00:00Z"
    next: "${utils.datetime.min(utils.datetime.plus(from, 6, 'HOURS'), utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES'))}"
```

**One partition per run.** The position is the first day that was not processed yet. A run reads the
partition of `${state.day.from}` and moves one day on, and never past today: today's partition is not
complete.

```yaml
system:
  state:
    store: gs://example-bucket/state/daily.json
    waits: [sinks.*]
    onEmpty: skip
    cursors:
      day:
        type: date
        initial: "2026-01-01"
        next: "${utils.datetime.min(utils.datetime.plus(from, 1, 'DAYS'), utils.datetime.currentDate('UTC'))}"
sources:
  - name: partition
    module: storage
    parameters:
      input: gs://example-bucket/events/dt=${state.day.from}/*.avro
      format: avro
```

When the position has reached today, `next` is today as well and the range is empty. Without `onEmpty` the
pipeline would still run, and `${state.day.from}` would name today's partition, read while it is being
written: every such run writes the part it finds, before the run of the day after takes the whole
partition. **`onEmpty: skip`** makes such a run do
nothing: when no cursor moved, no module is built, so nothing is read, written or committed, and the job
that is submitted is an empty one that succeeds (a [Cloud Run service](deploy/cloud-run-service.md)
answers `SKIPPED` instead of `DONE`). A step that waits on `system.state` is not built either: it
does not run in a skipped run. `onEmpty: run`, the default, is right for a range used as
a filter (`>= from AND < until`), where an empty range reads nothing by itself. With several cursors, a
run is skipped only when none of them moved. A dry run assembles the whole config whatever the ranges are,
and says that a run would be skipped.

## The changes of a Spanner change stream

A change stream carries what a query on a time column cannot see: deletes, and every state a row went
through. The `spanner` source reads a past range of it in batch with `changeStream.bounded: true`
([parameters](module/source/spanner.md#bounded-change-stream-read-batch)):

```yaml
system:
  state:
    store: gs://example-bucket/state/mydatabase_cdc.json
    waits: [to_replica]
    cursors:
      cdc:
        initial: "2026-01-01T00:00:00Z"
        next: "${utils.datetime.currentTimestamp(-1, 'MINUTES', 'MINUTES')}"

sources:
  - name: changes
    module: spanner
    parameters:
      projectId: myproject
      instanceId: myinstance
      databaseId: mydatabase
      mode: changeDataCapture
      changeStream:
        changeStreamName: MyChangeStream
        bounded: true
        inclusiveStartAt: "${state.cdc.from}"
        exclusiveEndAt: "${state.cdc.until}"

transforms:
  - name: normalize
    module: cdc
    inputs: [changes]
    parameters:
      format: spanner
      accumulate: true                # the last change of each row

sinks:
  - name: to_replica
    module: spanner
    inputs: [normalize]
    parameters:
      projectId: myproject
      instanceId: myinstance
      databaseId: myreplica
      table: "${table}"
      cdc: true
```

- The changes are read in no order, hence `accumulate: true`. It needs a change stream that records whole rows
  (`value_capture_type = 'NEW_ROW'`): the default records only the changed columns, and those changed by the
  earlier changes of a row would be lost.
- The tables are written in no order either. Spanner refuses a child row (interleaved table, foreign key) written
  before its parent: with such tables, write the parents with a sink of their own, let the sink of the children
  wait on it (`waits`), and name both in `state.waits`. A parent that is deleted is then deleted before its
  children: the replica's child tables need `ON DELETE CASCADE`, or Spanner refuses the delete.
- The boundary is the commit timestamp, and a change stream returns every change committed up to the end of the
  range: no lag is needed for late rows. The minute above only keeps the end in the past.
- `initial` must not be before the change stream was created, and the runs must stay within its retention
  period (7 days by default). A position older than that makes the job fail, and the changes that are gone
  have to be recovered in another way (a full read of the table).

To bring BigQuery tables up to date instead, replace the transform and the sink by the following, and name
`to_bigquery` in `state.waits`. The changes of a run are applied with one `MERGE` per table, limited to the partitions
of the changed rows (the change stream needs `value_capture_type = 'NEW_ROW_AND_OLD_VALUES'`, see
[Batch apply with MERGE](module/sink/bigquery.md#batch-apply-with-merge)):

```yaml
transforms:
  - name: normalize
    module: cdc
    inputs: [changes]
    parameters:
      format: spanner                 # no accumulate

sinks:
  - name: to_bigquery
    module: bigquery
    inputs: [normalize]
    parameters:
      table: "myproject.mydataset.${table}"
      cdc: true
      method: FILE_LOADS
      mergePartitionFilter: true
```

## Conditions the config has to meet

None of these is checked for you.

1. **Writes that tolerate a replay.** A range is written again after a failure or an overlap. With the
   bigtable sink use `timestampType: field` (or `fixed`), so a replay overwrites the same cells; the default
   `server` adds a cell version per replay and lets an older overlapping run overwrite newer values.
   Use an upsert for a database sink. A write that accumulates (`ADD_TO_CELL`, an append to a table without
   deduplication) does not fit this pattern.
2. **A failed record has to fail the job.** A record routed to a dead letter leaves the job successful:
   the commit fires and that row is never read again. So set no `failFast: false`, on the modules of the flow
   or in `system.failure` (the modules inherit it; unset in both places, a module's `failFast` is `true` in
   batch). A fail-fast module fails the job on a write its IO gives up on as well, whatever failure sinks
   `system.failure` declares: only a module whose `failFast` is `false` routes records to them. With
   `system.state` this one is checked for what the modules send to the failure sinks: the commit refuses
   when a step it covers sent a record there ([above](#records-sent-to-the-failure-sinks), with the case it
   does not see). By hand, with the building blocks, it is not.
3. **Every step that has to receive the data is named in `state.waits`**, or is upstream of a named one
   ([above](#what-the-commit-covers)).
4. **A boundary column that does not go back in time.** A row whose `updated_at` is before `until` but which
   becomes visible after the query ran is never read. Use an ingestion or update time rather than an event
   time, and give `next` a lag (five minutes above) longer than the delay with which rows appear.
5. **One object per pipeline.** Two configs that share a `store` share a position.

## Running it

- **Schedule it as any batch job** (Cloud Scheduler, a workflow), as a single task: a job that runs several
  tasks (Cloud Batch, a Cloud Run job with `taskCount` above one) is refused, because each task would decide
  a range and commit it on its own.
- **Who reads and who writes.** The object is read by the process that runs the config (on Dataflow the Flex
  Template launcher) and written by the workers. Both run as the job's service account, which needs
  `storage.objects.get` and `storage.objects.list` to read, and `storage.objects.create` and
  `storage.objects.delete` to replace the object (for example `roles/storage.objectUser` on the bucket).
  Without the permission to list, Cloud Storage answers "forbidden" instead of "not found" for an object that
  does not exist yet, and the first run fails instead of starting from `initial`.
- **The bucket must exist.** A path whose bucket does not exist is an error when the config is loaded, not
  a first run.
- **Launched from the Pipeline Builder or the MCP server**, the server reads the object to check the config
  (it needs the two read permissions) and hands the job the config with `system.state` as declared: the job
  reads the object itself, so the range it takes is decided when the job starts, not when it was launched.
- **Validation and dry run** read the object and write nothing. The report shows the range each cursor would
  take and what the commit waits for. A run in the Pipeline Builder that is not a dry run (`run-pipeline`
  without `dryRun`) is a real run: it writes to the sinks and moves the position.
- **See the position**: `gcloud storage cat gs://example-bucket/state/events_to_bigtable.json`.

  ```json
  {
    "version": 1,
    "cursors": { "window": "2026-12-05T02:55:00Z" },
    "run": { "id": "…", "jobName": "…", "from": { "window": "2026-12-05T01:55:00Z" }, "committedAt": "…" }
  }
  ```

  `run` describes the run that committed last: its job name, the positions it started from and when it
  committed.
- **Move the position** (skip a range, or go back): write the object, with `version` and `cursors` — `run` is
  not needed.

  ```bash
  echo '{"version":1,"cursors":{"window":"2026-03-01T00:00:00Z"}}' \
    | gcloud storage cp - gs://example-bucket/state/events_to_bigtable.json
  ```

  Do it while no run is in progress, or that run's commit is refused.
- **Process the pending range in pieces** (a long backlog): cap `next` at a distance from the position
  ([a bounded catch-up](#a-position-computed-from-the-one-before)), or make the upper bound an arg,
  `next: "${args.until}"` with a default in `system.args`, and pass it at launch
  (`--parameters=args.until=2026-02-01T00:00:00Z`).
- **Run the pending range without moving the position** (a rehearsal of a changed config, a run into
  other destinations): `commit: false`. The run reads the positions and takes the ranges, and the commit
  step completes without writing (`SKIPPED`): the object keeps its content and its generation, and a step
  that waits on `system.state` still runs. To decide it at launch, make it an arg:
  `commit: "${args.commit}"` with `commit: "true"` in `system.args`, and `--parameters=args.commit=false`.
- **Process a past range again without touching the position**: make the store an arg as well
  (`store: "${args.statePath}"`), write a scratch object holding the lower bound as above, and launch with
  `args.statePath` pointing at it and `args.until` as the upper bound. With `commit: false` the scratch
  object is left as it is, and serves again.

## Limits

- **Batch only.** `system.state` in a streaming pipeline is refused: a streaming job keeps its position in the
  runner's checkpoints and in the source.
- **The position is computed when the config is loaded.** That covers a time range over a source that
  filters on a time column (BigQuery, Spanner, the JDBC family, Datastore, Firestore, an HTTP API with time
  parameters), a partition or a run number per run. A position that only the data knows — the largest id
  that was read, a page token — cannot be committed this way.
- **A position is one plain value** of at most 4096 bytes, without any of `$ # { } < ' " \`: it is read into
  the config text. The object holds at most 65536 bytes: a config whose positions would not fit (many
  cursors with long positions) is refused when it is loaded.
- **Cloud Storage only.**
- **Declared by the config that is run**, not by a config brought in by `system.imports`. The modules of an
  imported config can read `${state.<cursor>.from}` and `${state.<cursor>.until}` of the config that imports
  them.
- **A range cannot be given at launch** other than through args, as shown above, and no history of the
  commits is kept: the object holds the last one. Object versioning on the bucket keeps the earlier ones.

## By hand, with the building blocks

`system.state` is made of three building blocks, each usable on its own:

| building block | what it does here |
|---|---|
| [`utils.storage` in args](system.md#a-value-kept-between-runs-in-args) | reads the committed position from a Cloud Storage object when the config is loaded |
| [`waits: [sinks.*]`](README.md#waiting-on-a-sink-waits) | makes the commit follow every sink of the pipeline |
| [storage action with `ifGenerationMatch`](module/action/storage.md#conditional-write) | writes the new position, unless another run wrote one in the meantime |

The same pipeline written with them:

```yaml
system:
  args:
    statePath: gs://example-bucket/state/events_to_bigtable.txt
    # the position the last successful run committed; the second argument is used while there is none
    from: "${utils.storage.read('${args.statePath}', '2026-01-01T00:00:00Z')}"
    # the generation of the object as read for `from` (0 while it does not exist)
    fromGeneration: "${utils.storage.generation('${args.statePath}')}"
    # evaluated once when the config is loaded: five minutes ago, truncated to the minute
    until: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"

sources:
  - name: increment
    module: bigquery
    parameters:
      query: |-
        SELECT *
        FROM `myproject.mydataset.events`
        WHERE updated_at >= TIMESTAMP('${args.from}')
          AND updated_at <  TIMESTAMP('${args.until}')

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

actions:
  - name: commit
    module: storage
    waits: [sinks.*]                # after every sink
    parameters:
      output: ${args.statePath}
      content: "${args.until}"
      ifGenerationMatch: ${args.fromGeneration}
```

What is the same: the outcomes of [What happens when](#what-happens-when) for a failure, a retried commit
and an overlap, and the [conditions](#conditions-the-config-has-to-meet).

### What differs from system.state

- **The object holds the position alone**, as plain text (`2026-12-05T02:55:00Z`), not a JSON object. Move it
  with `echo '2026-03-01T00:00:00Z' | gcloud storage cp - gs://…`; a trailing newline is ignored. Keep two
  values in two objects.
- **A retried commit is recognised by its content**, not by a run id: an object that already holds exactly
  the value to write counts as written. Two runs that commit the same value are therefore not told apart.
- **An empty range still commits**: the object is written again with the same value.
- **A record sent to a failure sink does not stop the commit** (condition 2).
- **Nothing checks the order**: an `until` before `from` is written as it is. Passing `args.from` and
  `args.until` of a past range at launch moves the position back, unless `args.statePath` points at a scratch
  object.
- **Launched from the Pipeline Builder or the MCP server**, the server reads the object and hands the job a
  config in which `from`, `fromGeneration` and `until` are already values. The job does not read the object
  again, so the server needs the read permissions and the workers the write permissions.
- **An arg passed at launch wins over the declaration**: `args.until` to process a backlog in pieces,
  `args.from` alone to go back and catch up to now.
- **Not in an imported config.** `utils.storage` is read in the args of the config that is launched. A
  config brought in by `system.imports` is loaded again by the job that runs it, so a read there would not
  be the one the position of the run came from: it is an error. Declare the arg in the importing config:
  its args are the imported config's too (`${args.from}` there).
