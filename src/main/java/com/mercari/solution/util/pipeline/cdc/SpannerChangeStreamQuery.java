package com.mercari.solution.util.pipeline.cdc;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Statement;
import com.mercari.solution.util.cloud.google.SpannerUtil;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.dao.ChangeStreamResultSet;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.dao.DaoFactory;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.dao.PartitionMetadataTableNames;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.mapper.ChangeStreamRecordMapper;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.mapper.MapperFactory;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.ChangeStreamRecord;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.InitialPartition;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.model.PartitionMetadata;

import java.time.Duration;
import java.util.HashSet;
import java.util.function.Consumer;

/**
 * The change stream query of {@link SpannerBoundedChangeStreamRead} against a Spanner database, with the
 * query and the record parser of Beam's connector. GoogleSQL databases and change streams of partition
 * mode {@code IMMUTABLE_KEY_RANGE} (the default) only: see {@link #validate}.
 *
 * <p>An error of Spanner is never taken for the end of a partition. In particular a range that is no
 * longer within the retention period ({@code OUT_OF_RANGE}) fails the read.</p>
 */
public class SpannerChangeStreamQuery implements SpannerBoundedChangeStreamRead.ChangeStreamQuery {

    private static final Dialect DIALECT = Dialect.GOOGLE_STANDARD_SQL;
    private static final String PARTITION_MODE_IMMUTABLE = "IMMUTABLE_KEY_RANGE";
    // only tells an idle query from a stuck one, as the range is in the past
    private static final long HEARTBEAT_MILLIS = 10_000L;
    // a query lasts as long as the steps fused with the read take to process its records
    private static final Duration QUERY_TIMEOUT = Duration.ofHours(2);

    private final DaoFactory daoFactory;
    private final MapperFactory mapperFactory;

    public SpannerChangeStreamQuery(
            final SpannerConfig spannerConfig,
            final String changeStreamName,
            final Options.RpcPriority priority,
            final String jobName) {

        final SpannerConfig config = spannerConfig.withExecuteStreamingSqlRetrySettings(RetrySettings.newBuilder()
                .setInitialRpcTimeoutDuration(QUERY_TIMEOUT)
                .setMaxRpcTimeoutDuration(QUERY_TIMEOUT)
                .setTotalTimeoutDuration(QUERY_TIMEOUT)
                .build());
        // The factory also makes the access to the metadata table of the connector. That part is not used here:
        // no table of this name is ever read or created.
        this.daoFactory = new DaoFactory(
                config, changeStreamName, null,
                config, PartitionMetadataTableNames.generateRandom(config.getDatabaseId().get()),
                priority, jobName, DIALECT, DIALECT, false);
        this.mapperFactory = new MapperFactory(DIALECT);
    }

    @Override
    public void query(
            final String partitionToken,
            final Timestamp start,
            final Timestamp end,
            final Consumer<ChangeStreamRecord> consumer) {

        final String token = partitionToken == null ? InitialPartition.PARTITION_TOKEN : partitionToken;
        // what the mapper copies into the metadata of the records, which the output does not carry
        final PartitionMetadata partition = PartitionMetadata.newBuilder()
                .setPartitionToken(token)
                .setParentTokens(new HashSet<>())
                .setStartTimestamp(start)
                .setEndTimestamp(end)
                .setHeartbeatMillis(HEARTBEAT_MILLIS)
                .setState(PartitionMetadata.State.RUNNING)
                .setWatermark(start)
                .setCreatedAt(start)
                .build();
        final ChangeStreamRecordMapper mapper = mapperFactory.changeStreamRecordMapper();
        try(final ChangeStreamResultSet resultSet = daoFactory.getChangeStreamDao()
                .changeStreamQuery(token, null, start, end, HEARTBEAT_MILLIS)) {

            while(resultSet.next()) {
                mapper.toChangeStreamRecords(partition, resultSet, resultSet.getMetadata()).forEach(consumer);
            }
        }
    }

    /** Throws {@link IllegalArgumentException} when the change stream is not one the bounded read supports. */
    public static void validate(
            final String projectId,
            final String instanceId,
            final String databaseId,
            final String changeStreamName,
            final boolean emulator) {

        try(final Spanner spanner = SpannerUtil.connectSpanner(projectId, 1, 1, 1, false, emulator)) {
            final DatabaseClient client = spanner.getDatabaseClient(DatabaseId.of(projectId, instanceId, databaseId));
            if(!DIALECT.equals(client.getDialect())) {
                throw new IllegalArgumentException("supports GoogleSQL databases only. the dialect of "
                        + databaseId + " is " + client.getDialect());
            }
            final Statement statement = Statement.newBuilder("""
                            SELECT o.OPTION_VALUE
                            FROM INFORMATION_SCHEMA.CHANGE_STREAMS AS s
                            LEFT JOIN INFORMATION_SCHEMA.CHANGE_STREAM_OPTIONS AS o
                              ON o.CHANGE_STREAM_NAME = s.CHANGE_STREAM_NAME AND o.OPTION_NAME = 'partition_mode'
                            WHERE s.CHANGE_STREAM_NAME = @name
                            """)
                    .bind("name").to(changeStreamName)
                    .build();
            try(final ReadOnlyTransaction transaction = client.singleUseReadOnlyTransaction();
                final ResultSet resultSet = transaction.executeQuery(statement)) {

                if(!resultSet.next()) {
                    throw new IllegalArgumentException("found no change stream: " + changeStreamName + " in the database: " + databaseId);
                }
                final String partitionMode = resultSet.isNull(0) ? PARTITION_MODE_IMMUTABLE : resultSet.getString(0);
                if(!PARTITION_MODE_IMMUTABLE.equalsIgnoreCase(partitionMode)) {
                    throw new IllegalArgumentException("supports change streams of partition mode "
                            + PARTITION_MODE_IMMUTABLE + " only. the partition mode of " + changeStreamName + " is " + partitionMode);
                }
            }
        }
    }

}
