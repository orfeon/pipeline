---
type: Action Module
title: Storage Action Module
description: Writes a small file from the triggering records — the control-plane counterpart of the storage sink. Use it to keep execution result histories (e.g. the file list a storage sink emitted) as a JSONL object, write templated summary reports, or create marker files (e.g. an empty _SUCCESS object with trigger once). Supports GCS/S3/local paths via the Beam filesystems.
tags: [action, storage, gcs, file, history, marker, report, trigger, workflow]
timestamp: 2026-08-19T00:00:00Z
---

# Storage Action Module

Action module (`actions` section, `module: storage`) that writes a small file from the triggering records. It is the control-plane counterpart of the [storage sink](../sink/storage.md): the sink writes datasets (with formats, schemas and sharding), while this action writes execution artifacts — result histories, summary reports, marker files. See [action modules](README.md) for the `actions` section, trigger semantics and the output envelope.

Each execution creates (or overwrites) the object at `output` in full. With `trigger: perElement`, include element fields in the `output` template so firings do not overwrite each other. Paths use the Beam filesystems (GCS `gs://…`, S3 `s3://…`, or local).

## Content

- With `content` set: the rendered template becomes the file body. Template variables: the element's fields for `perElement`; `elements` (list of field maps) and `size` for `collect` (and `once`, where the list is empty).
- Without `content`: the elements are written as JSON Lines — one JSON object per element (an empty file for `trigger: once`, useful as a marker/`_SUCCESS` object).

## Parameters

| parameter | optional | type   | description                                                                                       |
|-----------|----------|--------|-----------------------------------------------------------------------------------------------------|
| output    | required | String | Destination path (template-able), e.g. `gs://bucket/history/latest.jsonl`.                           |
| content   | optional | String | Template for the file body. Omit to write the elements as JSON Lines.                                |
| ifGenerationMatch | optional | String | Write only while the object is at this generation (template-able); `0`: only while it does not exist. Cloud Storage only. See [Conditional write](#conditional-write). |

## Conditional write

With `ifGenerationMatch` the object is written only while it is at the given
[generation](https://cloud.google.com/storage/docs/request-preconditions): the write and the check are one
request, so two writers cannot both pass.

- `ifGenerationMatch: 0` — create only: the object must not exist.
- `ifGenerationMatch: <generation>` — replace only the version that was read. The generation of an object
  as the config load read it is available in args as `utils.storage.generation(path)` (see
  [A value kept between runs in args](../../system.md#a-value-kept-between-runs-in-args)), which is `0`
  while the object does not exist: one config covers the first run and the following ones.

When the object is at another generation:

- if it already holds exactly the content to write, the action succeeds without writing (the payload ends
  with `already written`). This is what a firing executed again finds after its write went through — a
  retried bundle, a request whose answer was lost — and it keeps the action safe to retry. It also means
  that create-only does not tell two writers of the same content apart: to use an object as a lock, put
  something unique to the run in its content.
- otherwise nothing is written and the firing fails without being retried: another writer changed the
  object after that generation was read.

The condition is supported for `gs://bucket/object` paths only. On success the payload carries the new
generation.

Besides the permissions to write (`storage.objects.create`, and `storage.objects.delete` to replace an
object), the workers need `storage.objects.get` and `storage.objects.list`: a refused write is followed by a
read of the object, to tell "already written" from a conflict (for example `roles/storage.objectUser` on the
bucket).

## Output

One envelope record per execution (see [action modules](README.md#output-envelope)); `jobId` is the written path.

## Examples

### Example 1: Keep the written-file list of a storage sink as a history object

```yaml
sinks:
  - name: store
    module: storage
    inputs: [input]
    parameters:
      output: gs://my-bucket/export/data
      format: avro
actions:
  - name: history
    module: storage
    trigger: collect
    inputs: [store]                # storage sink emits {sink, path, timestamp} records
    parameters:
      output: gs://my-bucket/history/latest.jsonl
```

### Example 2: Templated summary report

```yaml
actions:
  - name: report
    module: storage
    trigger: collect
    inputs: [store]
    parameters:
      output: gs://my-bucket/reports/summary.txt
      content: |
        ${size} files written:
        <#list elements as e>
        - ${e.path}
        </#list>
```

### Example 3: Marker file after other steps complete

```yaml
actions:
  - name: success_marker
    module: storage
    waits: [store, load]
    parameters:
      output: gs://my-bucket/export/_SUCCESS
      content: ""
```

`waits: [sinks.*]` stands for every sink of the pipeline (see
[Waiting on a sink](../../README.md#waiting-on-a-sink-waits)).

### Example 4: Commit a position after the sinks, unless another run did

The position a scheduled job processed up to, kept in an object: read into args when the config is loaded,
and replaced once every sink is done — only if the object is still the one that was read. The full pattern
and its conditions are in [Incremental batch](../../incremental.md).

```yaml
system:
  args:
    statePath: gs://my-bucket/state/events.txt
    from: "${utils.storage.read('${args.statePath}', '2026-01-01T00:00:00Z')}"
    fromGeneration: "${utils.storage.generation('${args.statePath}')}"
    until: "${utils.datetime.currentTimestamp(-5, 'MINUTES', 'MINUTES')}"
actions:
  - name: commit
    module: storage
    waits: [sinks.*]
    parameters:
      output: ${args.statePath}
      content: "${args.until}"
      ifGenerationMatch: ${args.fromGeneration}
```
