# Spark Options

Spark runner options

These options configure the [Apache Spark runner](https://beam.apache.org/documentation/runners/spark/) for pipeline execution.

Beam has two Spark runners. The jar built with the `spark` profile contains both, and `--runner` on the command line
selects one:

| runner                         | description                                                                                                                                              |
|--------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| SparkRunner                    | Built on RDDs. The server's launch target and the [BigQuery stored procedure](../deploy/bigquery-spark-procedure.md) always use this one.                 |
| SparkStructuredStreamingRunner | Built on Datasets and Spark Structured Streaming, for batch and (since Beam 2.79) streaming pipelines. Beam calls it experimental. It refuses to start a streaming pipeline that uses a custom trigger, accumulating panes, session windows or an unbounded side input, and has no ordered state in streaming, which the `buffer` source of the [query](../module/transform/query.md) transform needs. |

> **In streaming, `SparkStructuredStreamingRunner` can write a record more than once.** It runs a step again for every
> place its output is used ([Beam issue 41198](https://github.com/apache/beam/issues/41198), open as of Beam 2.79), and a
> sink can be such a step: its results and its failed records are two outputs. In a test, the `http` sink sent each
> record twice. Use `SparkRunner` for streaming pipelines that write to an external system; in the same test it sent each
> record once, and so did `SparkStructuredStreamingRunner` in batch.

The jar is built for Spark 4.0, the only Spark 4 release line that Beam 2.79 names as supported. It also runs on Spark
4.2, the version of the Dataproc Serverless runtime that the [server](../deploy/server.md) launches on by default: batch
and streaming pipelines were tested there with `SparkRunner`. `SparkStructuredStreamingRunner` runs only batch pipelines
on Spark 4.2; a streaming pipeline fails at the start with a `NoSuchMethodError`.

## Spark common pipeline options

For both runners.

| parameter                             | type    | description                                                                                                                                              |
|---------------------------------------|---------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| sparkMaster                           | String  | The Spark master URL. Use `local[*]` for local mode, `spark://host:port` for standalone, `yarn` for YARN, or `k8s://https://host:port` for Kubernetes.  |
| checkpointDir                         | String  | A checkpoint directory for streaming resilience. Used to store intermediate state for fault tolerance.                                                    |
| storageLevel                          | String  | The [storage level](https://spark.apache.org/docs/latest/rdd-programming-guide.html#rdd-persistence) for caching data. Default is `MEMORY_ONLY` with `SparkRunner` and `MEMORY_AND_DISK` with `SparkStructuredStreamingRunner`. |
| enableSparkMetricSinks                | Boolean | Enable reporting metrics to Spark metric sinks. Default is `true`.                                                                                       |
| preferGroupByKeyToHandleHugeValues    | Boolean | Prefer GroupByKey over Combine for handling huge values. Can avoid OOM issues with large values at the cost of performance. Default is `false`.           |

## Spark pipeline options

For `SparkRunner`. Of these, `SparkStructuredStreamingRunner` reads only `maxRecordsPerBatch` and `filesToStage`; its own
streaming options are given on the command line, such as `--maxBatchDurationMillis` (a micro-batch starts every so many
milliseconds and reads its source no longer than that, 500 by default) and `--watermarkDelayMillis` (how long the
watermark waits for late records, 0 by default).

| parameter                | type          | description                                                                                                                            |
|--------------------------|---------------|----------------------------------------------------------------------------------------------------------------------------------------|
| bundleSize               | Long          | The size of the bundle for read and write operations. Controls how data is partitioned.                                                |
| batchIntervalMillis      | Long          | The batch interval in milliseconds for the Spark streaming context.                                                                    |
| checkpointDurationMillis | Long          | The checkpoint duration in milliseconds for Spark streaming.                                                                           |
| maxRecordsPerBatch       | Long          | The maximum number of records a micro-batch reads from a streaming source. Default is no limit.                                        |
| minReadTimeMillis        | Long          | The minimum read time in milliseconds for micro-batch reads.                                                                           |
| readTimePercentage       | Double        | The percentage of batch interval to use as the read time. Value between 0 and 1.                                                       |
| cacheDisabled            | Boolean       | Disable RDD caching. Set to `true` to reduce memory usage at the cost of recomputation. Default is `false`.                            |
| usesProvidedSparkContext | Boolean       | Use a provided Spark context instead of creating a new one. Useful for testing or embedding in existing Spark applications.             |
| filesToStage             | Array<String> | A list of local files to stage on all Spark workers. Useful for distributing additional resources or configuration files.               |

#### Example

```yaml
options:
  streaming: true
  spark:
    sparkMaster: "k8s://https://k8s-apiserver:443"
    checkpointDir: "gs://bucket/checkpoints"
    batchIntervalMillis: 1000
    storageLevel: MEMORY_AND_DISK
```
