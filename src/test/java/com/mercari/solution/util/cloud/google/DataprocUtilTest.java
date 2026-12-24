package com.mercari.solution.util.cloud.google;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

public class DataprocUtilTest {

    @Test
    public void testBatchBody() {
        // DataprocServerlessLauncher passes the config JSON-escaped
        final String body = DataprocUtil.createBatchBody("gs://bucket/pipeline.jar", "4.0", null, null,
                Map.of("--config", "{\\\"sources\\\":[]}"));
        final JsonObject batch = new Gson().fromJson(body, JsonObject.class);

        final JsonObject sparkBatch = batch.getAsJsonObject("sparkBatch");
        Assertions.assertEquals("com.mercari.solution.MPipeline", sparkBatch.get("mainClass").getAsString());
        Assertions.assertEquals("gs://bucket/pipeline.jar", sparkBatch.getAsJsonArray("jarFileUris").get(0).getAsString());
        Assertions.assertEquals("--config={\"sources\":[]}", sparkBatch.getAsJsonArray("args").get(0).getAsString());
        Assertions.assertEquals("4.0", batch.getAsJsonObject("runtimeConfig").get("version").getAsString());
    }

    @Test
    public void testBatchBodyNamesWhatRuntime4ChangedTheDefaultOf() {
        final JsonObject batch = new Gson()
                .fromJson(DataprocUtil.createBatchBody("gs://bucket/pipeline.jar", "4.0", null, null, Map.of()), JsonObject.class);

        final JsonObject properties = batch.getAsJsonObject("runtimeConfig").getAsJsonObject("properties");
        // else the premium tier
        Assertions.assertEquals("standard", properties.get("dataproc.tier").getAsString());
        // else a Lakehouse catalog, which needs the BigLake API
        Assertions.assertEquals("spark_catalog", properties.get("spark.sql.defaultCatalog").getAsString());
        final JsonObject executionConfig = batch.getAsJsonObject("environmentConfig").getAsJsonObject("executionConfig");
        // else a network that Google manages
        Assertions.assertEquals("default", executionConfig.get("subnetworkUri").getAsString());
        // else one hour
        Assertions.assertEquals("14400s", executionConfig.get("ttl").getAsString());
    }

    @Test
    public void testBatchBodySubnetwork() {
        final String subnetwork = "projects/host/regions/asia-northeast1/subnetworks/spark";
        final JsonObject batch = new Gson()
                .fromJson(DataprocUtil.createBatchBody("gs://bucket/pipeline.jar", "4.0", null, subnetwork, Map.of()), JsonObject.class);
        Assertions.assertEquals(subnetwork, batch.getAsJsonObject("environmentConfig")
                .getAsJsonObject("executionConfig").get("subnetworkUri").getAsString());
    }

    @Test
    public void testBatchBodyServiceAccount() {
        final String serviceAccount = "server@project.iam.gserviceaccount.com";
        Assertions.assertEquals(serviceAccount, executionConfig(serviceAccount).get("serviceAccount").getAsString());
        // a server that runs as a person: the batch uses the credentials of that person
        Assertions.assertFalse(executionConfig(null).has("serviceAccount"));
    }

    private static JsonObject executionConfig(final String serviceAccount) {
        return new Gson()
                .fromJson(DataprocUtil.createBatchBody("gs://bucket/pipeline.jar", "4.0", serviceAccount, null, Map.of()), JsonObject.class)
                .getAsJsonObject("environmentConfig").getAsJsonObject("executionConfig");
    }

}
