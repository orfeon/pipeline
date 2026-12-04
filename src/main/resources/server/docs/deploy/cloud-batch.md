# Run Pipeline on Cloud Batch (DirectRunner / Prism)

The container image built with the `direct` profile
(see [Deploy Direct Runner](README.md#deploy-direct-runner-for-local-execution)) or the `prism` profile
runs as the tasks of a [Batch](https://cloud.google.com/batch/docs/get-started) job, on Compute Engine VMs
that Batch creates for the job and deletes afterwards. Choose it over [Cloud Run Jobs](cloud-run-jobs.md)
when the work is split into many parallel tasks or needs a machine shape of your own.

The image's entrypoint already launches `com.mercari.solution.MPipeline` with `--runner=DirectRunner`
(or `PrismRunner`), so a task only supplies the pipeline arguments (`--config=...` and optional
`--args.*=...`) as the container's `commands`.

## Prerequisites

* The `direct` (or `prism`) profile image is pushed to Artifact Registry.
* A service account for the job's VMs, with:
  * Batch Agent Reporter (`roles/batch.agentReporter`) and Logs Writer (`roles/logging.logWriter`) on the
    project — Batch itself needs these;
  * read access to the image (`roles/artifactregistry.reader` on the repository) and to the config
    (e.g. `roles/storage.objectViewer` for a config on GCS);
  * access to every source/sink the pipeline touches (BigQuery, Spanner, Pub/Sub, ...).
* For whoever submits the job: Batch Job Editor (`roles/batch.jobsEditor`) on the project and Service
  Account User (`roles/iam.serviceAccountUser`) on that service account.

## Submit a job

Describe the job in a JSON file:

```json
{
  "taskGroups": [
    {
      "taskSpec": {
        "runnables": [
          {
            "container": {
              "imageUri": "{region}-docker.pkg.dev/{deploy_project}/{template_repo_name}/direct:latest",
              "commands": [
                "--config=gs://{bucket}/{path/to/config.yaml}",
                "--args.targetDate=2026-08-08"
              ]
            }
          }
        ],
        "computeResource": { "cpuMilli": 4000, "memoryMib": 14336 },
        "maxRetryCount": 0,
        "maxRunDuration": "3600s"
      },
      "taskCount": 1,
      "taskCountPerNode": 1
    }
  ],
  "allocationPolicy": {
    "serviceAccount": { "email": "{service_account_email}" },
    "instances": [ { "policy": { "machineType": "e2-standard-4" } } ]
  },
  "logsPolicy": { "destination": "CLOUD_LOGGING" }
}
```

```sh
gcloud batch jobs submit {job_name} \
  --project={project} \
  --location={region} \
  --config=job.json
```

* `commands`: appended to the image's entrypoint as its arguments. The `--config` inside `commands` is the
  pipeline's config; the `--config` of `gcloud batch jobs submit` is this job file.
* `logsPolicy`: without `CLOUD_LOGGING` the logs of the run are **not kept** — Batch's default destination
  preserves nothing.
* `allocationPolicy.serviceAccount`: when omitted, the VMs run as the Compute Engine default service account.
* `maxRetryCount`: the process exits non-zero when the pipeline fails, which makes Batch retry the task up to
  this count. Keep it at 0 unless the pipeline is safe to re-run (e.g. idempotent sinks).
* `maxRunDuration`: raise it to cover your batch runtime.

## Specify the config

The `--config` value accepts the same forms as on Cloud Run Jobs (a GCS path, a Parameter Manager version, an
Artifact Registry path, `data:` base64): see [Specify the config](cloud-run-jobs.md#specify-the-config).
Template placeholders `${args.xxx}` are filled from `--args.xxx={value}` entries of `commands`. Each entry of
`commands` is one argument as written, so a value holding commas (inline JSON) needs no special quoting.

## Size the VM and the memory

* The JVM heap is 75% of the memory the container sees (50% on the prism image, which shares the rest with
  the prism process), and DirectRunner / Prism hold pipeline data in memory. Make sure what the container
  sees is the task's own share: run one task per VM (`taskCountPerNode: 1`) on a machine type sized for one
  task, as in the example. To put several tasks on a VM, cap each container yourself with
  `"options": "--memory=8g"` next to `imageUri` — do not rely on `memoryMib` alone to do it. (`options` is
  ignored when `enableImageStreaming` is set.)
* `computeResource` and the machine type must agree: Batch uses `cpuMilli` / `memoryMib` to decide how many
  tasks fit on a VM.
* DirectRunner parallelism defaults to the number of cores the container sees
  (tune with the `options.direct.targetParallelism` config option).
* The prism image bundles a linux/amd64 binary: use an x86 machine type. See
  [Prism Options](../options/prism.md#the-bundled-binary-prism-image).

## Run parallel tasks

A job with several tasks starts the same container with the same `commands` once per task: without anything
else, every task runs the whole pipeline and does the same work (the pipeline logs a warning at startup when it
sees that). What differs per task is its environment, which a config reads in an args value as `${env.<NAME>}`.

### By task index

Batch sets `BATCH_TASK_INDEX` (0-based) and `BATCH_TASK_COUNT` in every task (and `BATCH_TASK_RETRY_ATTEMPT`,
0 on a task's first attempt):

```yaml
system:
  args:
    taskIndex: "${env.BATCH_TASK_INDEX!'0'}"
    taskCount: "${env.BATCH_TASK_COUNT!'1'}"
sources:
  - name: input
    module: bigquery
    parameters:
      query: |-
        SELECT * FROM `myproject.mydataset.events`
        WHERE MOD(ABS(FARM_FINGERPRINT(id)), ${args.taskCount}) = ${args.taskIndex}
sinks:
  - name: output
    module: storage
    inputs: [input]
    parameters:
      output: gs://example-bucket/events/part-${args.taskIndex}
      format: avro
```

```json
      "taskCount": 8,
      "parallelism": 4,
      "taskCountPerNode": 1
```

### By per-task variables

Batch can also give each task its own variables, with `taskEnvironments` in place of `taskCount` (the number
of tasks is the length of the list). Name them `MPIPELINE_ENV_*` and the config reads them directly, with no
index arithmetic:

```json
      "taskEnvironments": [
        { "variables": { "MPIPELINE_ENV_REGION": "tokyo", "MPIPELINE_ENV_DATE": "2026-08-08" } },
        { "variables": { "MPIPELINE_ENV_REGION": "osaka", "MPIPELINE_ENV_DATE": "2026-08-08" } },
        { "variables": { "MPIPELINE_ENV_REGION": "nagoya", "MPIPELINE_ENV_DATE": "2026-08-09" } }
      ],
      "parallelism": 3,
      "taskCountPerNode": 1
```

```yaml
system:
  args:
    region: "${env.MPIPELINE_ENV_REGION!'tokyo'}"
    date: "${env.MPIPELINE_ENV_DATE!'2026-08-08'}"
```

Each task must select its own part of the input and write to its own destination; a retried task gets the
same index and variables. The readable variables and the rules are in
[Environment variables in args](../system.md#environment-variables-in-args).

## Notes

* The Pipeline Builder's **Launch** and the MCP `launch-pipeline` tool have no Cloud Batch target, and the
  job tools (`get-job`, `get-job-logs`, ...) do not read Batch jobs: submit and watch them with `gcloud` or
  the console.
* The pipeline process waits for the pipeline result and exits non-zero on anything but a DONE terminal
  state, so a task's success or failure reflects the pipeline outcome.
* The GCP project (`options.gcp.project`) defaults to the project the VM runs in, resolved from the
  metadata server (see [GCP options](../options/gcp.md)).
* The `direct` image disables DirectRunner's per-element enforcement checks in its entrypoint; re-enable
  them through the config options, as described for [Cloud Run Jobs](cloud-run-jobs.md#notes).
