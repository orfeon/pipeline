# System configuration

`system` defines pipeline system configurations.
The following items can be defined as system.

| parameter | type                          | description                                                                                     |
|-----------|-------------------------------|-------------------------------------------------------------------------------------------------|
| args      | Map<String,String\>           | Default values of variables at pipeline startup, which can also be rewritten by Template Engine |
| context   | String                        | Specify pipeline execution path.                                                                |
| imports   | Array<Import\>                | Configuration to import external config files.                                                  |
| failure   | Failure                       | Configure Pipeline-wide handling of failed processes. including dead-letter sink definitions    |
| state     | [State](#state)               | Positions kept between the runs of a batch pipeline, for a job that resumes from where the last run ended |

## args

args defines default values in config variables.
Variables can be overwritten during pipeline execution.
Variables defined earlier in args can be referenced in later variables.
You can also use the built-in template function within args definitions to dynamically generate values.

In the following example, the timezone variable is first specified in args, then used as an argument to dynamically generate the next today variable using a built-in template function.

```yaml:example
system:
  args:
    timezone: "Asia/Tokyo"
    today: "${utils.datetime.currentDate('${args.timezone}')}"
sources:
  - name: bigquery_source
    module: bigquery
    parameters:
      query: SELECT * FROM table WHERE date > '${args.today}'
```

As shown in the example above, you can override the args.today defined in config.yaml by specifying it in parameters at runtime.

```bash
gcloud dataflow flex-template run recovery-attribute \
    --template-file-gcs-location=gs://xxx/template \
    --parameters=config=gs://xxx.yaml \
    --parameters=args.today="'2020-08-01T00:00:00Z'"
```

Note the scope of template evaluation: template expressions (FreeMarker) are evaluated inside **args values** (once, at config load — as in the `today` example above) and inside module parameters that are documented as runtime templates (e.g. the select transform's `text` function, the bigquery action's `perElement` parameters). Over the rest of the config text only exact `${args.<name>}` placeholders are substituted — any other `${...}` expression written directly in a module parameter (for example in a `filter` value) is **not** evaluated and stays a literal string. When a parameter needs a computed value such as the current date, define it as an args default and reference it with `${args.<name>}`.

### Environment variables in args

An args value can read an environment variable of the process that runs the pipeline, as `${env.<NAME>}`.
Processes started with the same config and the same args then run differently: the typical case is a job split
into parallel tasks (Cloud Batch, a Cloud Run job with several tasks, a Kubernetes indexed Job, an AWS Batch
array job), where every task gets the same container arguments and only its environment tells it which part of
the work is its own.

```yaml:example
system:
  args:
    taskIndex: "${env.BATCH_TASK_INDEX!'0'}"
    taskCount: "${env.BATCH_TASK_COUNT!'1'}"
    region: "${['tokyo','osaka','nagoya'][(env.BATCH_TASK_INDEX!'0')?number]}"
sources:
  - name: input
    module: bigquery
    parameters:
      query: |-
        SELECT * FROM `myproject.mydataset.events`
        WHERE region = '${args.region}'
          AND MOD(ABS(FARM_FINGERPRINT(id)), ${args.taskCount}) = ${args.taskIndex}
sinks:
  - name: output
    module: storage
    inputs: [input]
    parameters:
      output: gs://example-bucket/events/${args.region}/part-${args.taskIndex}
      format: avro
```

- `env` exists only inside args values. Reference the arg (`${args.taskIndex}`) from module parameters and from
  `system.context` — a `${env.…}` written anywhere else is not evaluated.
- Only these variables are readable; any other name is an error, with or without a default:

  | variables | set by |
  |-----------|--------|
  | `BATCH_TASK_INDEX`, `BATCH_TASK_COUNT`, `BATCH_TASK_RETRY_ATTEMPT` | Cloud Batch |
  | `CLOUD_RUN_TASK_INDEX`, `CLOUD_RUN_TASK_COUNT`, `CLOUD_RUN_TASK_ATTEMPT`, `CLOUD_RUN_EXECUTION`, `CLOUD_RUN_JOB` | Cloud Run jobs |
  | `JOB_COMPLETION_INDEX` | Kubernetes indexed Job |
  | `AWS_BATCH_JOB_ARRAY_INDEX`, `AWS_BATCH_JOB_ARRAY_SIZE`, `AWS_BATCH_JOB_ATTEMPT`, `AWS_BATCH_JOB_ID` | AWS Batch |
  | `BIGQUERY_PROC_PARAM.<parameter>` | BigQuery, for each input parameter of a [stored procedure for Apache Spark](https://cloud.google.com/bigquery/docs/spark-procedures) |
  | any name starting with `MPIPELINE_ENV_` | you, on the container or the job |

  To hand another variable to the config, set it under a `MPIPELINE_ENV_` name (e.g. `MPIPELINE_ENV_STAGE=prod` → `${env.MPIPELINE_ENV_STAGE!'dev'}`). Resolved args are logged and kept in the config text of the run, so do not pass secrets this way.
- A parameter of a BigQuery stored procedure for Apache Spark is read as `${env.BIGQUERY_PROC_PARAM.<parameter>}`
  (or `${env['BIGQUERY_PROC_PARAM.<parameter>']}`), so one procedure runs the same config for whatever it is
  called with: `date: "${env.BIGQUERY_PROC_PARAM.target_date!'2026-01-01'}"` for
  `CALL mydataset.my_pipeline('2026-12-04')`. BigQuery passes the value JSON encoded; it is decoded for you — a
  string arrives without its quotes, a number or boolean as its text, and a `NULL` parameter reads as not set.
  The value is supplied by whoever calls the procedure, so it must be a plain value: one holding any of
  `$ # { } < ' " \` is refused — a struct and an array holding strings among them. An array of numbers or
  booleans holds none of these and arrives as its JSON text (`[1,2]`). How to create such a procedure, with its
  config fixed, is in [Run Pipeline as a BigQuery stored procedure for Apache Spark](deploy/bigquery-spark-procedure.md).
- A variable that is not set makes the config fail to load, unless the expression gives a default with `!`
  (`${env.BATCH_TASK_INDEX!'0'}`). Give one whenever the config is also loaded where the variable is not set:
  a local run, a dry run, or the Pipeline Builder / MCP server validating it. Put the default in parentheses
  before applying anything else to the value — `(env.BATCH_TASK_INDEX!'0')?number`, `(env.BATCH_TASK_INDEX!'0') == '0'`
  — because `!` otherwise takes the rest of the expression as the default.
- Values are strings; indexes start at 0 on every platform listed. Convert with `?number` for arithmetic.
- An arg passed at startup wins over the declaration, as for any arg: `--args.taskIndex=3` reproduces one
  task's run anywhere.
- The variable is read once, by the process that loads the config (`MPipeline`), not by the workers of a
  distributed runner. On Dataflow that process is the Flex Template launcher, which has no task variables.
- When a config is launched from the Pipeline Builder or the MCP `launch-pipeline` tool, the server leaves the
  env-derived args (and the args that refer to them) unresolved in the config it hands to the job: each task
  resolves them itself. The launch response lists their declaration instead of a value.
- Every task runs the whole pipeline, so the config is responsible for the tasks not doing the same work
  twice: select a distinct part of the input per task, and write to a distinct destination per task (include
  the index in the output path or table name), as in the example above. A retried task gets the same index.
  A process that is one of several tasks (`BATCH_TASK_COUNT`, `CLOUD_RUN_TASK_COUNT` or
  `AWS_BATCH_JOB_ARRAY_SIZE` above 1) and whose config reads nothing from the environment logs a warning at
  startup. Job definitions: [Cloud Batch](deploy/cloud-batch.md), [Cloud Run Jobs](deploy/cloud-run-jobs.md#run-parallel-tasks).

Since `system.context` is ordinary config text, an env-derived arg can also choose which modules run
(see [context](#context)): `context: "${args.mode}"` with
`mode: "${((env.CLOUD_RUN_TASK_INDEX!'0') == '0')?then('first', 'rest')}"`.

### A value kept between runs in args

An args value can read a small Cloud Storage object when the config is loaded, with `utils.storage`. A value
that one run left behind — the position it processed up to — is then a literal in the next run's config.

| function | returns |
|----------|---------|
| `utils.storage.read(path)` | The content of the object. It is an error when the object does not exist. |
| `utils.storage.read(path, default)` | The content of the object, or `default` while the object does not exist (the first run). |
| `utils.storage.generation(path)` | The [generation](https://cloud.google.com/storage/docs/request-preconditions) of the object as it was read, `0` while it does not exist. |

```yaml:example
system:
  args:
    statePath: gs://example-bucket/state/events.txt
    from: "${utils.storage.read('${args.statePath}', '2026-01-01T00:00:00Z')}"
    fromGeneration: "${utils.storage.generation('${args.statePath}')}"
    until: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"
sources:
  - name: increment
    module: bigquery
    parameters:
      query: |-
        SELECT * FROM `myproject.mydataset.events`
        WHERE updated_at >= TIMESTAMP('${args.from}')
          AND updated_at <  TIMESTAMP('${args.until}')
```

- `utils.storage` exists only inside args values, as `env` does. Reference the arg (`${args.from}`) from
  module parameters: a `${utils.storage.…}` written anywhere else is an error or is not evaluated.
- The object is read once per config load, by the process that loads the config, with its identity
  (`storage.objects.get` and `storage.objects.list`, e.g. `roles/storage.objectViewer`: without the
  permission to list, an object that does not exist yet is answered "forbidden" instead of "not found" and
  the load fails instead of taking the default). Every `read` and `generation` of the same path in that load
  answers from that one read, so the generation is the one of the content that was returned. This is what a
  write that must not replace another run's value is conditioned on: the storage action's
  [`ifGenerationMatch`](module/action/storage.md#conditional-write).
- Only `gs://bucket/object` paths are read. A file of the machine that loads the config is out of reach.
  The bucket must exist: a path whose bucket does not exist is an error, not "the object does not exist".
- It is not available in the args of a config brought in by [`system.imports`](#import): the process that
  runs the config loads its imports again and would read the object a second time. Declare the arg in the
  importing config: its args are the imported config's too.
- The object holds one plain value: at most 4096 bytes, and none of `$ # { } < ' " \` — the content is read
  into the config text, and whoever can write the object is not always who wrote the config. White space
  around the value (the newline at the end of a file) is dropped.
- The resolved value is logged and kept in the config text of the run, as for any arg. When a config is
  launched from the Pipeline Builder or the MCP `launch-pipeline` tool, the server reads the object and hands
  the job the values: the job does not read it again. The exception is an arg that also depends on `env`
  (a path with `${env.…}` in it): like every env-derived arg it is left to the process that runs the config.
- An arg passed at startup wins over the declaration (`--parameters=args.from=2026-02-01T00:00:00Z`); the
  object is then not read for that arg.

The whole pattern — read the position, process the range, commit the new position after the sinks — is
described in [Incremental batch](incremental.md). [`system.state`](#state) does all three from one
declaration.

## state

`state` declares the positions a batch pipeline keeps between runs, so that a scheduled job processes only
what arrived since the last run that succeeded. The config is loaded with the range of this run in it, and
the new positions are stored once the writes are complete. [Incremental batch](incremental.md) is the guide:
what a run does, what happens on a failure or an overlap, and what the config has to take care of.

| parameter | type | optional | description |
|-----------|------|----------|-------------|
| store | String | required | The Cloud Storage object the positions are kept in (`gs://bucket/object`). One object per pipeline. It is created by the first run that commits. |
| waits | Array<String\> | required | The steps (sinks or actions) whose completion commits the positions; `sinks.*` for every sink. No default. |
| onEmpty | Enum | optional | What a run does when no cursor moved (every range is empty): `run` (default; the pipeline runs over the empty ranges and nothing is stored) or `skip` (the run does nothing: no module is built). |
| onFailures | Enum | optional | What the commit does when a step it covers sent records to the failure sinks (only a step with `failFast: false` does): `refuse` (default; the positions are not stored and the job fails) or `commit` (they are stored all the same, for a dead letter that is replayed by other means). |
| commit | Boolean | optional | `false`: the run reads the positions, takes the ranges and stores none (the commit step completes without writing). Default `true`. Given through an arg (`"${args.commit}"`), the value is `true` or `false`: anything else is refused. |
| cursors | Map<String,Cursor\> | required | The positions, by name. A name holds letters, digits and `_`. |

Cursor:

| parameter | type | optional | description |
|-----------|------|----------|-------------|
| type | Enum | optional | `timestamp` (default; ISO 8601 with an offset, e.g. `2026-01-01T00:00:00Z`), `date` (`2026-01-01`), `integer` or `string` (ordered as text). |
| initial | String | required | The position before any run has committed. |
| next | String | required | The position this run commits. A template evaluated once, when the config is loaded: it reads the `utils` functions and, as `${from}`, the position committed before this run (`utils.datetime.plus` / `min` / `max` compute one from the other). |

```yaml:example
system:
  state:
    store: gs://example-bucket/state/events.json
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
```

- `${state.<cursor>.from}` is the position the last run committed (`initial` while there is none) and
  `${state.<cursor>.until}` the evaluated `next`. Both are put in the config text when it is loaded, like
  `${args.*}`, anywhere in the modules. Another name after `${state.<cursor>.` is an error.
- Args are resolved before the state: `store`, `initial` and `next` can use `${args.<name>}`, and an arg
  cannot read `${state.*}`.
- `next` must not be before the committed position: the config is then refused when it is loaded. When it is
  the same position the range is empty; the pipeline runs over it and nothing is stored. With
  `onEmpty: skip` a run in which no cursor moved builds no module at all, so nothing is read or written:
  that is for a position put in a name (the partition a run reads), where an empty range still names
  something. A dry run assembles the whole config either way.
- The positions are stored by a step of the pipeline, after the steps named in `waits` have completed. A sink
  or an action that is neither named nor upstream of a named one can fail after the positions moved: the
  assembly log and the dry run list them. The step is named `system.state` and can itself be named in the
  `waits` of another step.
- The store is written only if it is still what this run read: when another run committed in the meantime,
  the step fails and the job with it.
- A record that a step the commit covers sent to the failure sinks did not reach its destination, and the next
  run would not read it again: the commit then refuses and the job fails, unless `onFailures` is `commit`.
  The commit counts those records; it does not wait for the failure sinks to have written them.
- A position is one plain value: at most 4096 bytes, of the cursor's type, and none of `$ # { } < ' " \`.
  One read from the store that is not is refused, and is not shown in the error. The object holds at most
  65536 bytes: positions that would not fit together are refused when the config is loaded.
- Batch only, in a job that runs as a single task, and declared by the config that is run: a config brought
  in by [`imports`](#import) does not declare one, and its modules read the positions of the config that
  imports it.

## context

In context, module configurations for multiple contexts are defined within a single config file. By specifying the context at startup, pipeline processing can be easily switched.
(If no context is specified, all modules are used, causing conflicts with the same name and resulting in errors.)

The following config.yaml example uses context in an ML pipeline to switch between training and prediction paths.

```yaml:example
system:
  context: train
sources:
  - name: ml_source
    module: bigquery
    tags:
      - train
    parameters:
      table: xxx
  - name: ml_source
    tags:
      - prediction
    parameters:
      format: avro
      subscription: xxx
transforms:
  - name: feature
    inputs:
      - ml_source
    tags:
      - train
      - prediction
    parameters:
      groupFields:
        - user_id
      select:
        - name: moving_avg
          field: amount_field
          func: avg
          range:
            count: 10
sinks:
  - name: feature_sink
    module: bigquery
    tags:
      - feature
    inputs:
      - feature
    parameters:
      table: xxx
  - name: feature_sink
    module: pubsub
    tags:
      - prediction
    inputs:
      - feature
    parameters:
      topic: xxx
```

There are modules named `ml_source` and `feature_sink` in sources and sinks respectively, sharing the same name.
However, they have different tags in tags: `train` and `prediction`.
In transforms, the select module generating features is configured to compute the moving average of the specified number of recent values.
It generates the same features for both `training` and `prediction`.
Tags are specified for both `train` and `prediction`.

When `train` is specified in `system.context`, the pipeline is constructed using only modules (in this case, bigquery) where train is specified in tags for both sources and sinks.
(If `prediction` is specified in `system.context`, only pubsub is used for sources and sinks.)
The select module in transform is specified with both train and prediction in tags, so it is used in both contexts.

(Note: If no context is specified, all modules are used, causing a conflict with the same name and resulting in an error.)

## Import

Using imports, multiple config files defined separately can be combined into a single pipeline.

The following example config file contains no definitions for `sources`, `transforms`, or `sinks`; only the `system.imports` is specified.

The actual pipeline is defined in the config files specified by the `imports.files`. These files are loaded at startup, assembled into a single pipeline, and executed.
(The `base` parameter specifies the prefix for the config file paths.)

```yaml
system:
  imports:
    - base: gs://example-bucket/configs/
      files:
        - pipeline_1.yaml
        - pipeline_2.yaml
        - subdir/pipeline_3.yaml
```

This imports feature simply merges modules defined across multiple config files, so module names must stay unique across the files: a name declared more than once (by sources, transforms, sinks and actions alike, unless all but one are left out by `ignore` or `context`) is rejected at assembly.

## Failure

| parameter | type                | description                                                                                     |
|-----------|---------------------|-------------------------------------------------------------------------------------------------|
| failFast    | Boolean             | true: fail the job on the first error. false: keep running and route failed records to `sinks`  |
| union       | Boolean             | Collect the failure records of all modules into a single dead-letter output                      |
| sinks       | Array<FailureSink\> | Pipeline-wide dead-letter sink definitions                                                      |
| alterConfig | String              | Config (path or text) to assemble instead when assembling this pipeline throws                  |


In the `system.failure` parameter, behavior when errors occur can be specified across all modules.
parameter `failure.failFast` determines whether to immediately fail the job upon an error or continue processing normally.
If false is specified for `failure.failFast`, error records from each module will be saved to the dead-letter sink defined in the `failure.sinks` module.

Below is an example configuration for the dead-letter sink.

```yaml
system:
  failure:
    failFast: false
    union: false
    sinks:
    - name: pubsub_dead_letter_sink
      module: pubsub
      parameters:
        format: avro
        topic: xxx
sources:
  - name: pubsub_source
    module: pubsub
    parameters:
      format: avro
      subscription: xxx
sinks:
  - name: pubsub_sink
    inputs:
      - pubsub_source
    parameters:
      format: avro
      topic: xxx
```

In this config example, the failures section has been newly added.
Unlike regular sinks, the failures module does not require specifying inputs. It receives all data that fails processing in any module within the pipeline.
