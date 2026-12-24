package com.mercari.solution.module.transform;

import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.MCollection;
import com.mercari.solution.module.MElement;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.TreeMap;

/**
 * The transforms that keep a key's earlier records in ordered state, on an embedded Flink. Three records of one key
 * share a timestamp: up to Beam 2.78 the Flink runner kept only the last of them. Skipped unless the build runs with
 * -Pflink.
 */
public class StatefulOnFlinkTest {

    private static final String SOURCE = """
            sources:
              - name: input
                module: create
                timestampAttribute: ts
                parameters:
                  type: element
                  elements:
                    - { id: a, seq: 1, price: 1, ts: "2026-01-01T00:00:00Z" }
                    - { id: a, seq: 2, price: 10, ts: "2026-01-01T00:00:00Z" }
                    - { id: a, seq: 3, price: 100, ts: "2026-01-01T00:00:00Z" }
                    - { id: a, seq: 4, price: 1000, ts: "2026-01-01T00:05:00Z" }
                    - { id: b, seq: 1, price: 5, ts: "2026-01-01T00:00:00Z" }
                schema:
                  fields:
                    - { name: id, type: string }
                    - { name: seq, type: int64 }
                    - { name: price, type: int64 }
                    - { name: ts, type: timestamp }
            """;

    /** A record's range holds the records before its own timestamp, so a4 is the one that sees all of a's. */
    @Test
    public void testSelect() throws Exception {
        run("""
                transforms:
                  - name: output
                    module: select
                    inputs: [input]
                    parameters:
                      groupFields: [id]
                      select:
                        - name: id
                        - name: seq
                        - { name: total, op: sum, field: price, range: { count: 10 } }
                """, false, Map.of("a1", 1L, "a2", 10L, "a3", 100L, "a4", 1111L, "b1", 5L));
    }

    @Test
    public void testQueryBuffer() throws Exception {
        final String transforms = """
                transforms:
                  - name: output
                    module: query
                    inputs: [input]
                    parameters:
                      sql: |
                        SELECT INPUT.id AS id, INPUT.seq AS seq, SUM(h.price) AS total
                        FROM INPUT JOIN buf.history AS h ON INPUT.id = h.id
                        WHERE INPUT.seq = 4 OR INPUT.id = 'b'
                        GROUP BY INPUT.id, INPUT.seq
                      sources:
                        - name: buf
                          type: buffer
                          groupFields: [id]
                          maxCount: 100
                          tables: [{ name: history }]
                """;
        run(transforms, false, Map.of("a4", 1111L, "b1", 5L));
        run(transforms, true, Map.of("a4", 1111L, "b1", 5L));
    }

    private static void run(final String transforms, final boolean streaming, final Map<String, Long> expected) throws Exception {
        try {
            Class.forName("org.apache.beam.runners.flink.FlinkRunner");
        } catch (final ClassNotFoundException e) {
            Assumptions.abort("FlinkRunner is not on the classpath");
        }
        final Pipeline pipeline = Pipeline.create(PipelineOptionsFactory
                .fromArgs("--runner=FlinkRunner", "--flinkMaster=[local]", "--parallelism=1", "--streaming=" + streaming)
                .create());
        final Map<String, MCollection> outputs = MPipeline.apply(pipeline, Config.load(SOURCE + transforms));
        PAssert.that(outputs.get("output").getCollection()).satisfies(elements -> {
            final Map<String, Long> totals = new TreeMap<>();
            for(final MElement element : elements) {
                totals.put(element.getAsString("id") + element.getAsLong("seq"), element.getAsLong("total"));
            }
            Assertions.assertEquals(new TreeMap<>(expected), totals);
            return null;
        });
        Assertions.assertEquals(PipelineResult.State.DONE, pipeline.run().waitUntilFinish());
    }

}
