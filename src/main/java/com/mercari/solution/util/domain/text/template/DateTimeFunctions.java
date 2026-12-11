package com.mercari.solution.util.domain.text.template;

import com.mercari.solution.util.DateTimeUtil;

import java.math.BigDecimal;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;

public class DateTimeFunctions {

    public String formatTimestamp(Long epocMicros) {
        return formatTimestamp(epocMicros, null, null);
    }

    public String formatTimestamp(Instant timestamp) {
        return formatTimestamp(timestamp, null, null);
    }

    public String formatTimestamp(Long epocMicros, String pattern) {
        return formatTimestamp(epocMicros, pattern,null);
    }

    public String formatTimestamp(Instant timestamp, String pattern) {
        return formatTimestamp(timestamp, pattern,null);
    }

    public String formatTimestamp(Long epocMicros, String pattern, String timezone) {
        if(epocMicros == null) {
            return "";
        }
        final Instant timestamp = DateTimeUtil.toInstant(epocMicros);
        return formatTimestamp(timestamp, pattern, timezone);
    }

    public String formatTimestamp(Instant timestamp, String pattern, String timezone) {
        if(timestamp == null) {
            return "";
        }
        final LocalDateTime dateTime = getLocalDateTime(timestamp, timezone);
        final DateTimeFormatter formatter;
        if(pattern == null) {
            formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'");
        } else {
            formatter = DateTimeFormatter.ofPattern(pattern);
        }
        return dateTime.format(formatter);
    }

    public String formatDate(Integer epocDays) {
        return formatDate(epocDays, null);
    }

    public String formatDate(LocalDate localDate) {
        return formatDate(localDate, null);
    }

    public String formatDate(String dateStr) {
        return formatDate(dateStr, null);
    }

    public String formatDate(Integer epocDays, String pattern) {
        if(epocDays == null) {
            return "";
        }
        final LocalDate localDate = LocalDate.ofEpochDay(epocDays);
        return formatDate(localDate, pattern);
    }

    public String formatDate(String dateStr, String pattern) {
        if(dateStr == null) {
            return "";
        }
        final LocalDate localDate = DateTimeUtil.toLocalDate(dateStr);
        return formatDate(localDate, pattern);
    }

    public String formatDate(LocalDate localDate, String pattern) {
        if(localDate == null) {
            return "";
        }
        final DateTimeFormatter formatter;
        if(pattern == null) {
            formatter = DateTimeFormatter.ISO_DATE;
        } else {
            formatter = DateTimeFormatter.ofPattern(pattern);
        }
        return localDate.format(formatter);
    }

    public String formatTime(Long epocMicros) {
        return formatTime(epocMicros, null);
    }

    public String formatTime(LocalTime localTime) {
        return formatTime(localTime, null);
    }

    public String formatTime(Long epocMicros, String pattern) {
        if(epocMicros == null) {
            return "";
        }
        final LocalTime localTime = LocalTime.ofNanoOfDay(epocMicros * 1000L);
        return formatTime(localTime, pattern);
    }

    public String formatTime(LocalTime localTime, String pattern) {
        if(localTime == null) {
            return "";
        }
        final DateTimeFormatter formatter;
        if(pattern == null) {
            formatter = DateTimeFormatter.ISO_TIME;
        } else {
            formatter = DateTimeFormatter.ofPattern(pattern);
        }
        return localTime.format(formatter);
    }

    public LocalDate currentDate(final String zone) {
        return currentDate(zone, null, null);
    }

    public LocalDate currentDate(final String zone, final Long plusDays) {
        return currentDate(zone, plusDays, "DAYS");
    }

    public LocalDate currentDate(final String zone, final Long plusAmount, final String unit) {
        LocalDate localDate;
        if(zone == null) {
            localDate = LocalDate.now(ZoneOffset.UTC);
        } else {
            localDate = LocalDate.now(ZoneId.of(zone));
        }
        if(plusAmount != null && unit != null) {
            final ChronoUnit chronoUnit = ChronoUnit.valueOf(unit);
            localDate = localDate.plus(plusAmount, chronoUnit);
        }
        return localDate;
    }

    public LocalTime currentTime(final String zone) {
        return currentTime(zone, null, null);
    }

    public LocalTime currentTime(final String zone, final Long plusSeconds) {
        return currentTime(zone, plusSeconds, "SECONDS");
    }

    public LocalTime currentTime(final String zone, final Long plusAmount, final String unit) {
        LocalTime localTime;
        if(zone == null) {
            localTime = LocalTime.now(ZoneOffset.UTC);
        } else {
            localTime = LocalTime.now(ZoneId.of(zone));
        }
        if(plusAmount != null && unit != null) {
            final ChronoUnit chronoUnit = ChronoUnit.valueOf(unit);
            localTime = localTime.plus(plusAmount, chronoUnit);
        }
        return localTime;
    }

    public String currentDateTime(final String zone) {
        return currentDateTime(zone, 0L);
    }

    public String currentDateTime(final String zone, final Long plusSeconds) {
        return currentDateTime(zone, plusSeconds, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    }

    public String currentDateTime(final String zone, final Long plusSeconds, final String pattern) {
        final LocalDateTime localDateTime = LocalDateTime.now(ZoneId.of(zone));
        return DateTimeFormatter.ofPattern(pattern).format(localDateTime.plusSeconds(plusSeconds));
    }

    public Instant currentTimestamp() {
        return currentTimestamp(null, null, null);
    }

    public Instant currentTimestamp(final Long plusSeconds) {
        return currentTimestamp(plusSeconds, ChronoUnit.SECONDS.name(), null);
    }

    public Instant currentTimestamp(final Long plusAmount, final String unit) {
        return currentTimestamp(plusAmount, unit, null);
    }

    public Instant currentTimestamp(final String truncateUnit) {
        return currentTimestamp(null, null, truncateUnit);
    }

    public Instant currentTimestamp(final Long plusAmount, final String unit, final String truncateUnit) {
        LocalDateTime instant = LocalDateTime.now(ZoneOffset.UTC);
        if(plusAmount != null && unit != null) {
            final ChronoUnit chronoUnit = ChronoUnit.valueOf(unit);
            instant = instant.plus(plusAmount, chronoUnit);
        }
        if(truncateUnit != null) {
            final ChronoUnit chronoUnit = ChronoUnit.valueOf(truncateUnit);
            instant = instant.truncatedTo(chronoUnit);
        }
        return instant.toInstant(ZoneOffset.UTC);
    }

    public Integer currentEpochSeconds() {
        return currentEpochSeconds(null, null);
    }

    public Integer currentEpochSeconds(final Long plusSecond) {
        return currentEpochSeconds(plusSecond, ChronoUnit.SECONDS.name());
    }

    public Integer currentEpochSeconds(final Long plusAmount, final String unit) {
        Instant instant = Instant.now();
        if(plusAmount != null && unit != null) {
            final ChronoUnit chronoUnit = ChronoUnit.valueOf(unit);
            instant = instant.plus(plusAmount, chronoUnit);
        }
        return Long.valueOf(instant.getEpochSecond()).intValue();
    }

    public String year(Instant timestamp, String timezone) {
        if(timestamp == null) {
            return "";
        }
        final LocalDateTime dateTime = getLocalDateTime(timestamp, timezone);
        return Integer.valueOf(dateTime.getYear()).toString();
    }

    public String month(Instant timestamp, String timezone) {
        if(timestamp == null) {
            return "";
        }
        final LocalDateTime dateTime = getLocalDateTime(timestamp, timezone);
        return Integer.valueOf(dateTime.getMonthValue()).toString();
    }

    public String month(Instant timestamp, String timezone, Integer padding) {
        if(timestamp == null) {
            return "";
        }
        final LocalDateTime dateTime = getLocalDateTime(timestamp, timezone);
        return String.format("%0" + padding + "d", dateTime.getMonthValue());
    }

    public String day(Instant timestamp, String timezone) {
        if(timestamp == null) {
            return "";
        }
        final LocalDateTime dateTime = getLocalDateTime(timestamp, timezone);
        return Integer.valueOf(dateTime.getDayOfMonth()).toString();
    }

    public String day(Instant timestamp, String timezone, Integer padding) {
        if(timestamp == null) {
            return "";
        }
        final LocalDateTime dateTime = getLocalDateTime(timestamp, timezone);
        return String.format("%0" + padding + "d", dateTime.getDayOfMonth());
    }

    /**
     * A date or a timestamp shifted by an amount of a unit ({@code DAYS}, {@code HOURS}, {@code MONTHS}, ...),
     * as text of the kind that was given: {@code plus('2026-01-31', 1, 'DAYS')} is {@code 2026-02-01},
     * {@code plus('2026-01-01T00:00:00Z', 6, 'HOURS')} is {@code 2026-01-01T06:00:00Z}. The value is ISO 8601
     * text (a date, or a timestamp with an offset, whose offset is kept) or what the other functions return
     * ({@code currentDate}, {@code currentTimestamp}).
     */
    public String plus(final Object value, final Number amount, final String unit) {
        if(amount == null || unit == null) {
            throw new IllegalArgumentException("utils.datetime.plus takes a value, an amount and a unit, e.g. plus(value, 1, 'DAYS')");
        }
        // A number of a template reaches a Long parameter cut to its whole part: 0.5 DAYS would add nothing,
        // and a position computed that way would never move.
        final long wholeAmount;
        try {
            wholeAmount = new BigDecimal(amount.toString()).longValueExact();
        } catch (final ArithmeticException | NumberFormatException e) {
            throw new IllegalArgumentException("utils.datetime.plus: the amount must be a whole number, and "
                    + amount + " is not: use a smaller unit (12 HOURS for half a day)");
        }
        final ChronoUnit chronoUnit;
        try {
            chronoUnit = ChronoUnit.valueOf(unit);
        } catch (final IllegalArgumentException e) {
            throw new IllegalArgumentException("utils.datetime.plus: " + unit + " is not a unit (DAYS, HOURS, MINUTES, WEEKS, MONTHS, ...)");
        }
        final Point point = Point.of("utils.datetime.plus", value);
        try {
            return point.plus(wholeAmount, chronoUnit).text();
        } catch (final DateTimeException e) {
            throw new IllegalArgumentException("utils.datetime.plus: " + unit + " cannot be added to "
                    + (point.date != null ? "a date" : "a timestamp") + " (" + point.text() + ")");
        }
    }

    /**
     * The earlier of two dates or of two timestamps, as the text of the one that is: the upper bound of a
     * range that must not pass another one, e.g. {@code min(plus(from, 6, 'HOURS'), currentTimestamp())}.
     * Timestamps are compared as instants, whatever their offsets.
     */
    public String min(final Object first, final Object second) {
        final Point a = Point.of("utils.datetime.min", first);
        final Point b = Point.of("utils.datetime.min", second);
        return (a.compareTo("utils.datetime.min", b) <= 0 ? a : b).text();
    }

    /** The later of two dates or of two timestamps, as the text of the one that is. See {@link #min}. */
    public String max(final Object first, final Object second) {
        final Point a = Point.of("utils.datetime.max", first);
        final Point b = Point.of("utils.datetime.max", second);
        return (a.compareTo("utils.datetime.max", b) >= 0 ? a : b).text();
    }

    /**
     * A date, or a timestamp with the offset it was written with ({@code zulu}: written with {@code Z}).
     * {@code written} is the text it was read from, null when it was not read from text: a value that is
     * returned as it was given ({@code min}, {@code max}) keeps that text, as a position does.
     */
    private record Point(LocalDate date, OffsetDateTime timestamp, boolean zulu, String written) {

        static Point of(final String function, final Object value) {
            return switch (value) {
                case null -> throw new IllegalArgumentException(function + ": the value must not be null");
                case LocalDate localDate -> new Point(localDate, null, false, null);
                case Instant instant -> new Point(null, instant.atOffset(ZoneOffset.UTC), true, null);
                case OffsetDateTime offsetDateTime -> new Point(null, offsetDateTime, false, null);
                default -> {
                    final String text = value.toString().strip();
                    try {
                        yield new Point(LocalDate.parse(text), null, false, text);
                    } catch (final DateTimeException notADate) {
                        try {
                            yield new Point(null, OffsetDateTime.parse(text), text.endsWith("Z"), text);
                        } catch (final DateTimeException notAnOffsetDateTime) {
                            try {
                                // what a timestamp position also accepts: the end of a day written 24:00:00Z
                                yield new Point(null, Instant.parse(text).atOffset(ZoneOffset.UTC), true, text);
                            } catch (final DateTimeException notATimestamp) {
                                throw new IllegalArgumentException(function + ": " + text + " is neither a date (2026-01-01)"
                                        + " nor a timestamp with an offset (2026-01-01T00:00:00Z)");
                            }
                        }
                    }
                }
            };
        }

        Point plus(final long amount, final ChronoUnit unit) {
            return date != null
                    ? new Point(date.plus(amount, unit), null, false, null)
                    : new Point(null, timestamp.plus(amount, unit), zulu, null);
        }

        int compareTo(final String function, final Point other) {
            if((date == null) != (other.date == null)) {
                throw new IllegalArgumentException(function + ": a date and a timestamp cannot be compared ("
                        + text() + ", " + other.text() + ")");
            }
            return date != null
                    ? date.compareTo(other.date)
                    : timestamp.toInstant().compareTo(other.timestamp.toInstant());
        }

        String text() {
            if(written != null) {
                return written;
            }
            if(date != null) {
                return date.toString();
            }
            return zulu ? timestamp.toInstant().toString() : DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(timestamp);
        }

    }

    private static LocalDateTime getLocalDateTime(final Instant timestamp, final String timezone) {
        if(timezone == null) {
            return LocalDateTime.ofInstant(timestamp, ZoneOffset.UTC);
        } else {
            return LocalDateTime.ofInstant(timestamp, ZoneId.of(timezone));
        }
    }

}
