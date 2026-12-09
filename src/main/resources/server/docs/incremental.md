# Incremental batch: resume from where the last run ended

A job that runs on a schedule and processes only what arrived since the last run that succeeded: each run
reads from the position the previous one committed, and moves the position only after its own writes are
complete. A run that fails leaves the position where it was, so the next run takes the same range again.

It is written with three building blocks, each usable on its own:

| building block | what it does here |
|---|---|
| [`utils.storage` in args](system.md#a-value-kept-between-runs-in-args) | reads the committed position from a Cloud Storage object when the config is loaded |
| [`waits: [sinks.*]`](README.md#waiting-on-a-sink-waits) | makes the commit follow every sink of the pipeline |
| [storage action with `ifGenerationMatch`](module/action/storage.md#conditional-write) | writes the new position, unless another run wrote one in the meantime |

The position lives in one small object in Cloud Storage. There is no state table to create.

## The config

Every hour, the rows of a BigQuery table updated since the last run are written to Bigtable:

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
      timestampType: field          # a replayed range overwrites the same cells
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

- `from` and `until` are args, so they are fixed once, when the config is loaded, and the query and the
  commit use the same two values. The lower bound is a literal in the query: a partitioned table is pruned
  as with any constant.
- The first run finds no object: `from` is the default, `fromGeneration` is `0`, and the commit creates the
  object ("it must not exist").
- `commit` fires once the sinks have finished, also when the range held no row: the position then moves
  over the empty range.

## What happens when

| event | outcome |
|---|---|
| The job fails while reading or writing | `commit` does not fire. The next run reads the same `from` and takes the range again, up to its own `until`. |
| The writes succeed and `commit` fails | The same: the range is written again by the next run. |
| `commit` is executed twice (a retried bundle or request) | The second execution finds the object already holding the value it writes and succeeds without writing. |
| Two runs overlap (the next one starts while the previous one is still running) | Both were loaded from the same position, so both write their range. The one that commits first moves the position; the commit of the other is refused, because the object is no longer at the generation it read, and that job fails. The position is never moved back, and the next run starts from it. |
| Someone edits or deletes the object while a run is in progress | The commit of that run is refused, as above. |

Nothing is skipped in any of these, and a range can be written more than once. That is the contract:
**at least once, in order of commit**. It is not a lock: overlapping runs do their work twice.

## Conditions the config has to meet

None of these is checked for you.

1. **Writes that tolerate a replay.** A range is written again after a failure or an overlap. With the
   bigtable sink use `timestampType: field` (or `fixed`), so a replay overwrites the same cells; the default
   `server` adds a cell version per replay and lets an older overlapping run overwrite newer values.
   Use an upsert for a database sink. A write that accumulates (`ADD_TO_CELL`, an append to a table without
   deduplication) does not fit this pattern.
2. **A failed record has to fail the job.** A record routed to a dead letter leaves the job successful:
   `commit` fires and that row is never read again. So set no `failFast: false`, on the modules of the flow
   or in `system.failure` (the modules inherit it; unset in both places, a module's `failFast` is `true` in
   batch). A fail-fast module fails the job on a write its IO gives up on as well, whatever failure sinks
   `system.failure` declares: only a module whose `failFast` is `false` routes records to them.
3. **The commit waits on every sink that receives the data.** `waits: [sinks.*]` says so and keeps saying so
   when a sink is added. It is refused when a sink cannot be waited on (see
   [which sinks can](README.md#waiting-on-a-sink-waits)): name the sinks to wait on in that case, knowing that
   the position then moves whatever happens to the others.
4. **A boundary column that does not go back in time.** A row whose `updated_at` is before `until` but which
   becomes visible after the query ran is never read. Use an ingestion or update time rather than an event
   time, and give `until` a lag (five minutes above) longer than the delay with which rows appear.
5. **One object per pipeline.** Two configs that share a `statePath` share a position.

## Running it

- **Schedule it as any batch job** (Cloud Scheduler, a workflow). A run that finds nothing new is cheap and
  still commits.
- **Who reads and who writes.** The object is read by the process that loads the config (on Dataflow the
  Flex Template launcher; the server, when the job is launched from it) and written by the workers. The
  first needs `storage.objects.get` and `storage.objects.list` (for example `roles/storage.objectViewer` on
  the bucket): without the permission to list, Cloud Storage answers "forbidden" instead of "not found" for
  an object that does not exist yet, and the first run fails instead of taking the default. The workers
  need `storage.objects.create`, `storage.objects.delete` to replace an existing object, and
  `storage.objects.get` and `storage.objects.list` to look at the object when the write is refused (for
  example `roles/storage.objectUser` on the bucket).
- **The bucket must exist.** A path whose bucket does not exist is an error when the config is loaded, not
  a first run.
- **Launched from the Pipeline Builder or the MCP server**, the config is loaded by the server: it reads the
  position and hands the job a config in which `from`, `fromGeneration` and `until` are already values. The
  job does not read the object again.
- **Validation and dry run** read the object and write nothing.
- **See the position**: `gcloud storage cat gs://example-bucket/state/events_to_bigtable.txt`.
- **Move the position** (skip a range, or go back): write the object, e.g.
  `echo '2026-03-01T00:00:00Z' | gcloud storage cp - gs://example-bucket/state/events_to_bigtable.txt`.
  A trailing newline is ignored. Do it while no run is in progress, or that run's commit is refused.
- **Process the pending range in pieces** (a long backlog): pass an upper bound at launch,
  `--parameters=args.until=2026-02-01T00:00:00Z`. An arg passed at launch wins over the declaration.
- **Go back and catch up**: pass `args.from` alone. The run reads from there up to now and commits now.
- **Process a past range again without touching the position**: pass the range and a scratch object,
  `args.from`, `args.until` and `args.statePath=gs://example-bucket/state/scratch.txt`. Without the scratch
  object the run would commit that past `until` over the real position and move it back.

## Limits

- **Batch only.** A streaming job has no "after the writes": use the checkpointing of the streaming source.
- **The position is computed when the config is loaded.** That covers a time range over a source that
  filters on a time column (BigQuery, Spanner, the JDBC family, Datastore, Firestore, an HTTP API with time
  parameters). A position that only the data knows — the largest id that was read, a page token — cannot be
  committed this way.
- **The object holds one plain value** of at most 4096 bytes, without any of `$ # { } < ' " \`: it is read
  into the config text. Keep two values in two objects.
- **Cloud Storage only**, for the read and for the conditional write.
- **Not in an imported config.** `utils.storage` is read in the args of the config that is launched. A
  config brought in by `system.imports` is loaded again by the job that runs it, so a read there would not
  be the one the position of the run came from: it is an error. Declare the arg in the importing config:
  its args are the imported config's too (`${args.from}` there).
