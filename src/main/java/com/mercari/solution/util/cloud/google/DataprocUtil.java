package com.mercari.solution.util.cloud.google;

import com.google.gson.Gson;
import com.google.gson.JsonObject;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

public class DataprocUtil {

    private static final String ENDPOINT_BASE = "https://dataproc.googleapis.com/v1/projects/%s/locations/%s/";

    public static JsonObject launchServerlessBatchJob(
            final String jarFileUri,
            final String version,
            final String serviceAccount,
            final String subnetwork,
            final Map<String, String> args,
            final String project,
            final String region,
            final String batchId) {

        final String endpoint = String.format(ENDPOINT_BASE, project, region) + "batches" + (batchId != null ? "?batchId=" + batchId : "");
        final String body = createBatchBody(jarFileUri, version, serviceAccount, subnetwork, args);

        try(final HttpClient client = HttpClient.newHttpClient()) {
            final String accessToken = IAMUtil.getAccessToken().getTokenValue();
            final HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(endpoint))
                    .header("Authorization", "Bearer " + accessToken)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            if(response.statusCode() >= 400) {
                throw new RuntimeException("Failed to execute batch job. status: " + response.statusCode() + ", body: " + response.body());
            }
            return new Gson().fromJson(response.body(), JsonObject.class);
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Names the tier, the catalog, the subnetwork and the time limit that the runtimes up to 3.0 use when a request
     * leaves them out. Runtime 4.0 changed all four: to the premium tier (a higher rate, for an engine that speeds up
     * Spark SQL but not the RDDs of SparkRunner), a Lakehouse catalog (the batch is refused if the BigLake API is not
     * enabled in the project), a network managed by Google without Cloud NAT, VPC peering or Cloud VPN, and one hour.
     *
     * @param serviceAccount the account that the batch runs as. Null leaves it to the runtime: since 3.0 a batch then
     *                       runs with the credentials of the person who launches it, and Dataproc refuses the batch of a
     *                       service account
     * @param subnetwork name or URI of another subnetwork than {@code default}, or null
     */
    static String createBatchBody(
            final String jarFileUri,
            final String version,
            final String serviceAccount,
            final String subnetwork,
            final Map<String, String> args) {

        final JsonObject executionConfig = new JsonObject();
        if(serviceAccount != null) {
            executionConfig.addProperty("serviceAccount", serviceAccount);
        }
        executionConfig.addProperty("subnetworkUri", subnetwork == null ? "default" : subnetwork);
        executionConfig.addProperty("ttl", "14400s");
        final List<String> argsList = args.entrySet().stream()
                .map(e -> String.format("\"%s=%s\"",e.getKey() , e.getValue()))
                .toList();

        return String.format("""
            {
              "sparkBatch": {
                "mainClass": "com.mercari.solution.MPipeline",
                "jarFileUris": [
                  "%s"
                ],
                "args": %s
              },
              "runtimeConfig": {
                "version": "%s",
                "properties": {
                  "dataproc.tier": "standard",
                  "spark.sql.defaultCatalog": "spark_catalog"
                }
              },
              "environmentConfig": {
                "executionConfig": %s
              }
            }
            """, jarFileUri, argsList, version, executionConfig);
    }

}
