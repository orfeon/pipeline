package com.mercari.solution.util.pipeline.cdc;

import com.google.api.services.bigquery.model.JobConfiguration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class BigQueryChangeMergeTest {

    @Test
    public void testReservationOfQueryJobs() {
        final String reservation = "projects/p/locations/US/reservations/r";
        final JobConfiguration configuration = BigQueryChangeMerge
                .jobConfiguration(settings(reservation), "p.d.Orders", "SELECT 1");
        Assertions.assertEquals(reservation, configuration.getReservation());
        Assertions.assertEquals("SELECT 1", configuration.getQuery().getQuery());

        // left out of the request: the reservation assignments decide
        Assertions.assertNull(BigQueryChangeMerge
                .jobConfiguration(settings(null), "p.d.Orders", "SELECT 1").getReservation());
    }

    private static BigQueryChangeMerge.Settings settings(final String reservation) {
        return new BigQueryChangeMerge.Settings("sink", "p.d.staging", false, false, null, reservation);
    }

}
