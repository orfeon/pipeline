package com.google.cloud.bigtable.data.v2.models;

import com.google.protobuf.ByteString;

import java.io.Serializable;
import java.time.Instant;

/**
 * Test helper to build {@link ChangeStreamMutation} instances in-memory.
 * The factory methods of ChangeStreamMutation are package-private in the Bigtable client library,
 * so this helper is placed in the same package (test scope only).
 */
public class ChangeStreamMutationFactory {

    public static ChangeStreamMutation createUserMutation(
            final ByteString rowKey,
            final String sourceClusterId,
            final Instant commitTime,
            final int tieBreaker,
            final String token,
            final Instant estimatedLowWatermark,
            final String setCellFamily,
            final ByteString setCellQualifier,
            final long setCellTimestampMicros,
            final ByteString setCellValue,
            final String deleteFamilyName,
            final String deleteCellsFamily,
            final ByteString deleteCellsQualifier,
            final long deleteCellsStartTimestampMicros,
            final long deleteCellsEndTimestampMicros) {

        return ChangeStreamMutation.createUserMutation(rowKey, sourceClusterId, commitTime, tieBreaker)
                .setCell(setCellFamily, setCellQualifier, setCellTimestampMicros, setCellValue)
                .deleteFamily(deleteFamilyName)
                .deleteCells(
                        deleteCellsFamily,
                        deleteCellsQualifier,
                        Range.TimestampRange.create(deleteCellsStartTimestampMicros, deleteCellsEndTimestampMicros))
                .setToken(token)
                .setEstimatedLowWatermarkTime(estimatedLowWatermark)
                .build();
    }

    /** Cells of a column deleted by the garbage collection: no cluster applied this mutation. */
    public static ChangeStreamMutation createGcMutation(
            final ByteString rowKey,
            final Instant commitTime,
            final int tieBreaker,
            final String deleteCellsFamily,
            final ByteString deleteCellsQualifier,
            final long deleteCellsStartTimestampMicros,
            final long deleteCellsEndTimestampMicros) {

        return ChangeStreamMutation.createGcMutation(rowKey, commitTime, tieBreaker)
                .deleteCells(
                        deleteCellsFamily,
                        deleteCellsQualifier,
                        Range.TimestampRange.create(deleteCellsStartTimestampMicros, deleteCellsEndTimestampMicros))
                .setToken("token")
                .setEstimatedLowWatermarkTime(commitTime)
                .build();
    }

    /** A cell that is written, and a change of a kind that only a later version of the client library knows. */
    public static ChangeStreamMutation createUnknownMutation(
            final ByteString rowKey,
            final Instant commitTime,
            final String setCellFamily,
            final ByteString setCellQualifier) {

        final ChangeStreamMutation.Builder builder = ChangeStreamMutation
                .createUserMutation(rowKey, "cluster1", commitTime, 0)
                .setCell(setCellFamily, setCellQualifier, 1000L, ByteString.copyFromUtf8("v"));
        builder.entriesBuilder().add(new UnknownEntry());
        return builder
                .setToken("token")
                .setEstimatedLowWatermarkTime(commitTime)
                .build();
    }

    private record UnknownEntry() implements Entry, Serializable {}

    /** An input added to an aggregate cell, and an accumulator merged into the same cell. */
    public static ChangeStreamMutation createAggregateMutation(
            final ByteString rowKey,
            final String sourceClusterId,
            final Instant commitTime,
            final int tieBreaker,
            final String family,
            final ByteString qualifier,
            final long timestampMicros) {

        return ChangeStreamMutation.createUserMutation(rowKey, sourceClusterId, commitTime, tieBreaker)
                .addToCell(family, Value.rawValue(qualifier), Value.rawTimestamp(timestampMicros), Value.intValue(5L))
                .mergeToCell(family, Value.rawValue(qualifier), Value.rawTimestamp(timestampMicros), Value.rawValue(ByteString.copyFromUtf8("a")))
                .setToken("token")
                .setEstimatedLowWatermarkTime(commitTime)
                .build();
    }
}
