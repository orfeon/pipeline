package com.mercari.solution.util.domain.text.template;

import com.mercari.solution.util.TemplateUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;

/**
 * {@code utils.datetime.plus / min / max}: arithmetic on a date or a timestamp given as text, for a position
 * computed from the one before it (docs/design/incremental-state.md §3.7).
 */
public class DateTimeFunctionsTest {

    private final DateTimeFunctions functions = new DateTimeFunctions();

    @Test
    public void testPlusKeepsTheKindOfTheValue() {
        Assertions.assertEquals("2026-02-01", functions.plus("2026-01-31", 1L, "DAYS"));
        Assertions.assertEquals("2026-02-28", functions.plus("2026-01-31", 1L, "MONTHS"));
        Assertions.assertEquals("2025-12-31", functions.plus("2026-01-01", -1L, "DAYS"));

        Assertions.assertEquals("2026-01-01T06:00:00Z", functions.plus("2026-01-01T00:00:00Z", 6L, "HOURS"));
        Assertions.assertEquals("2026-02-01T00:00:00Z", functions.plus("2026-01-01T00:00:00Z", 1L, "MONTHS"));
        // the fraction and the offset of the text are kept
        Assertions.assertEquals("2026-01-01T00:00:30.500Z", functions.plus("2026-01-01T00:00:00.500Z", 30L, "SECONDS"));
        Assertions.assertEquals("2026-01-02T09:00:00+09:00", functions.plus("2026-01-01T09:00:00+09:00", 1L, "DAYS"));

        // what the other functions return
        Assertions.assertEquals("2026-01-02", functions.plus(LocalDate.parse("2026-01-01"), 1L, "DAYS"));
        Assertions.assertEquals("2026-01-01T00:05:00Z", functions.plus(Instant.parse("2026-01-01T00:00:00Z"), 5L, "MINUTES"));
        // white space around a value read from a file
        Assertions.assertEquals("2026-01-02", functions.plus(" 2026-01-01\n", 1L, "DAYS"));
    }

    @Test
    public void testPlusRefusesWhatItCannotAdd() {
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> functions.plus("2026-01-01", 1L, "HOURS"));
        Assertions.assertTrue(e.getMessage().contains("HOURS cannot be added to a date"), e.getMessage());

        e = Assertions.assertThrows(IllegalArgumentException.class, () -> functions.plus("2026-01-01", 1L, "DAY"));
        Assertions.assertTrue(e.getMessage().contains("DAY is not a unit"), e.getMessage());

        e = Assertions.assertThrows(IllegalArgumentException.class, () -> functions.plus("yesterday", 1L, "DAYS"));
        Assertions.assertTrue(e.getMessage().contains("yesterday is neither a date"), e.getMessage());

        // a timestamp without an offset names no instant
        Assertions.assertThrows(IllegalArgumentException.class, () -> functions.plus("2026-01-01T00:00:00", 1L, "DAYS"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> functions.plus(null, 1L, "DAYS"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> functions.plus("2026-01-01", null, "DAYS"));

        // an amount that is not whole is not cut to its whole part: half a day would add nothing
        e = Assertions.assertThrows(IllegalArgumentException.class, () -> functions.plus("2026-01-01", 0.5, "DAYS"));
        Assertions.assertTrue(e.getMessage().contains("the amount must be a whole number"), e.getMessage());
        Assertions.assertEquals("2026-01-02", functions.plus("2026-01-01", 1.0, "DAYS"));
    }

    @Test
    public void testMinAndMax() {
        Assertions.assertEquals("2026-01-01", functions.min("2026-01-02", "2026-01-01"));
        Assertions.assertEquals("2026-01-02", functions.max("2026-01-02", "2026-01-01"));
        Assertions.assertEquals("2026-01-01", functions.min("2026-01-01", LocalDate.parse("2026-01-01")));

        // as instants, whatever the offsets: 08:00+09:00 is the day before at 23:00Z, and keeps its text
        Assertions.assertEquals("2026-01-01T08:00:00+09:00", functions.min("2026-01-01T00:00:00Z", "2026-01-01T08:00:00+09:00"));
        Assertions.assertEquals("2026-01-01T00:00:00Z", functions.max("2026-01-01T00:00:00Z", "2026-01-01T08:00:00+09:00"));
        Assertions.assertEquals("2026-01-01T00:00:00Z", functions.min("2026-01-01T00:00:00Z", Instant.parse("2026-01-01T00:00:01Z")));
        // the one that is returned is the text that was given, not that instant written again
        Assertions.assertEquals("2026-01-01T00:00:00.5Z", functions.min("2026-01-01T00:00:00.5Z", "2026-01-02T00:00:00Z"));
        Assertions.assertEquals("2026-01-01T00:00:00+00:00", functions.max("2026-01-01T00:00:00+00:00", "2025-01-01T00:00:00Z"));
        // what a timestamp position also accepts: the end of a day
        Assertions.assertEquals("2026-01-02T06:00:00Z", functions.plus("2026-01-01T24:00:00Z", 6L, "HOURS"));

        final IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> functions.min("2026-01-01", "2026-01-01T00:00:00Z"));
        Assertions.assertTrue(e.getMessage().contains("a date and a timestamp cannot be compared"), e.getMessage());
    }

    /** As a template writes them: numbers and nested calls reach the functions as they do here. */
    @Test
    public void testInATemplate() {
        final Map<String, Object> data = Map.of("from", "2026-01-01T00:00:00Z", "day", "2026-01-31");
        Assertions.assertEquals("2026-02-01",
                TemplateUtil.executeStrictTemplate("${utils.datetime.plus(day, 1, 'DAYS')}", data));
        Assertions.assertEquals("2026-01-01T06:00:00Z", TemplateUtil.executeStrictTemplate(
                "${utils.datetime.min(utils.datetime.plus(from, 6, 'HOURS'), utils.datetime.currentTimestamp())}", data));
        // the clock is the earlier one once the step passes it
        final String capped = TemplateUtil.executeStrictTemplate(
                "${utils.datetime.min(utils.datetime.plus(from, 36500, 'DAYS'), utils.datetime.currentTimestamp('MINUTES'))}", data);
        Assertions.assertTrue(Instant.parse(capped).isBefore(Instant.now()), capped);
        Assertions.assertTrue(capped.endsWith(":00Z"), capped);
        Assertions.assertEquals("2026-01-31", TemplateUtil.executeStrictTemplate(
                "${utils.datetime.max(day, utils.datetime.currentDate('UTC', -36500))}", data));
        // a number of a template is not cut to a whole one on its way to the function
        final RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> TemplateUtil.executeStrictTemplate("${utils.datetime.plus(day, 0.5, 'DAYS')}", data));
        Throwable root = e;
        while(root.getCause() != null) {
            root = root.getCause();
        }
        Assertions.assertTrue(root.getMessage().contains("the amount must be a whole number"), root.getMessage());
    }

}
