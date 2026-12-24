# Run Pipeline as a BigQuery stored procedure for Apache Spark

The bundled jar built with the `spark` profile
(see [Build bundled jar](README.md#build-bundled-jar-for-apache-flink--apache-spark))
can run as a [BigQuery stored procedure for Apache Spark](https://cloud.google.com/bigquery/docs/spark-procedures):
a pipeline is then started from SQL with `CALL`, on serverless Spark, with the permissions of the
procedure's connection.

A procedure starts its main class without arguments, so `--config` and `--runner` cannot be passed.
Use the main class `com.mercari.solution.MPipelineProcedure` instead of `MPipeline`: it runs with
`SparkRunner` and with the config **fixed where the procedure is created**. Whoever calls the procedure
cannot choose the config — they only supply the parameters the config asks for.

## Prerequisites

* The bundled jar (`mvn clean package -DskipTests -Pspark`) uploaded to Cloud Storage.
* A [Spark connection](https://cloud.google.com/bigquery/docs/connect-to-spark) whose service account can
  read the jar and the config, and can access every source / sink the pipeline touches.
* A Spark runtime (`runtime_version`) that provides what the jar is built for: Spark 4, and Java 21 or later.

## Fix the config when creating the procedure

The config is looked up in this order.

### 1. The MPIPELINE_CONFIG environment variable

Set it through the procedure's `properties`, as the driver environment variable `MPIPELINE_CONFIG`.
The value takes any form `--config` accepts:

| Form | Example |
| --- | --- |
| GCS path | `gs://{bucket}/{path/to/config.yaml}` |
| Parameter Manager parameter version | `projects/{project}/locations/{location}/parameters/{parameter}/versions/{version}` |
| The config itself, base64 encoded | `data:{base64 of the config}` |

```sql
CREATE OR REPLACE PROCEDURE `{project}.{dataset}.daily_load`(target_date DATE)
WITH CONNECTION `{project}.{location}.{connection}`
OPTIONS (
  engine = "SPARK",
  runtime_version = "{runtime_version}",
  main_class = "com.mercari.solution.MPipelineProcedure",
  jar_uris = ["gs://{bucket}/pipeline-bundled-{version}.jar"],
  properties = [
    ("spark.dataproc.driverEnv.MPIPELINE_CONFIG", "gs://{bucket}/configs/daily_load.yaml")
  ]
)
LANGUAGE JAVA;
```

With `data:` the whole config is part of the `CREATE PROCEDURE` statement (`base64 -w0 config.yaml` gives
the text to put after `data:`); a large config is better referenced than embedded.

`spark.dataproc.driverEnv.*` is a property of the serverless Spark service the procedure runs on. BigQuery
rejects a property it does not support when the procedure is created (`Attempted to set unsupported
properties`): if this one is rejected in your environment, fix the config through a jar instead.

### 2. A config file in a jar

When `MPIPELINE_CONFIG` is not set, the config is read from the classpath, from a file named
`mpipeline-config.yaml` (or `mpipeline-config.yml` / `mpipeline-config.json`). Pack it in a jar of its own
and add that jar to `jar_uris`, next to the bundled jar:

```sh
cp path/to/config.yaml mpipeline-config.yaml
jar cf daily_load-config.jar mpipeline-config.yaml
gcloud storage cp daily_load-config.jar gs://{bucket}/configs/
```

```sql
CREATE OR REPLACE PROCEDURE `{project}.{dataset}.daily_load`(target_date DATE)
WITH CONNECTION `{project}.{location}.{connection}`
OPTIONS (
  engine = "SPARK",
  runtime_version = "{runtime_version}",
  main_class = "com.mercari.solution.MPipelineProcedure",
  jar_uris = [
    "gs://{bucket}/pipeline-bundled-{version}.jar",
    "gs://{bucket}/configs/daily_load-config.jar"
  ]
)
LANGUAGE JAVA;
```

Exactly one such file may be on the classpath: two of them (in one jar or across jars) is an error rather
than a choice made by the order of the classpath.

## Receive the procedure's parameters

BigQuery passes each input parameter to the application as the environment variable
`BIGQUERY_PROC_PARAM.<parameter>`. A config reads it in an args value and uses the arg as usual:

```yaml
system:
  args:
    targetDate: "${env.BIGQUERY_PROC_PARAM.target_date!'2026-01-01'}"
sources:
  - name: input
    module: bigquery
    parameters:
      query: SELECT * FROM `myproject.mydataset.events` WHERE event_date = '${args.targetDate}'
sinks:
  - name: output
    module: bigquery
    inputs: [input]
    parameters:
      table: myproject.mydataset.daily_events
```

```sql
CALL `{project}.{dataset}.daily_load`('2026-12-04');
```

* A parameter the config does not read has no effect: the caller reaches the pipeline only through the
  args the config declares.
* The value must be a plain value — one holding any of `$ # { } < ' " \` is refused, which rules out
  structs and arrays that hold strings. An array of numbers or booleans holds none of these and arrives as
  its JSON text (`[1,2]`). A `NULL` parameter reads as not set, so the default after `!` applies.
* Give a default so that the same config also loads where the variable is not set (a local run, a dry
  run, the Pipeline Builder).
* Output (`OUT` / `INOUT`) parameters are not supported.

The rules for `${env.…}` are in [Environment variables in args](../system.md#environment-variables-in-args).

## Notes

* The procedure's definition, `properties` included, is visible to everyone who can read the routine: do
  not put secrets in an embedded config. Reference them from the config instead (e.g. Secret Manager).
* With a `gs://` config or a config jar, whoever can overwrite that object changes what the procedure
  runs. Restrict write access to the bucket to the people who may create the procedure.
* The config's format is detected from its content, and `--config` is refused if given: nothing on the
  caller's side selects the config, its format or its context.
* `MPipelineProcedure` also runs with `spark-submit`, for trying a procedure's config outside BigQuery;
  pipeline options other than `--config` are passed through:

  ```sh
  MPIPELINE_CONFIG=path/to/config.yaml spark-submit \
    --class com.mercari.solution.MPipelineProcedure \
    --master {spark_master_url} \
    target/pipeline-bundled-{version}.jar
  ```
