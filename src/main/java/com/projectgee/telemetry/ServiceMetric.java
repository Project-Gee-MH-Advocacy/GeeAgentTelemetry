package com.projectgee.telemetry;

import com.projectgee.telemetry.AttemptMetrics.ExportResult;
import com.projectgee.telemetry.AttemptMetrics.Outcome;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Aggregate service measurements, separate from the v1 observation vocabulary.
 * Times are microseconds. Each duration lands in exactly one band (upper bound inclusive).
 */
public enum ServiceMetric {
    UNRESOLVED, PEAK_UNRESOLVED, DUPLICATE_ENDINGS, CONFLICTING_ENDINGS,
    MIN_DURATION_US, MAX_DURATION_US,
    READY_DURATION_US, UNAVAILABLE_DURATION_US, CANCELLED_DURATION_US,
    TIMED_OUT_DURATION_US, INTERRUPTED_DURATION_US,
    DURATION_LE_100_MS, DURATION_100_TO_250_MS, DURATION_250_TO_500_MS,
    DURATION_500_TO_1000_MS, DURATION_1000_TO_5000_MS, DURATION_5000_TO_10000_MS,
    DURATION_GT_10000_MS,
    EXPORT_SENT, EXPORT_FAILED, EXPORT_INTERRUPTED, EXPORT_BUSY, EXPORT_EMPTY,
    SCHEDULE_REJECTED, SENT_OBSERVATIONS, DROPPED_OBSERVATIONS,
    EXPORT_DURATION_US, MAX_EXPORT_DURATION_US, MAX_BATCH_SIZE, MAX_PENDING_AGE_US;

    /** Guarded by the collector lock. No unbounded keys, samples or request references. */
    static final class Window {
        private final EnumMap<ServiceMetric, Long> values = new EnumMap<>(ServiceMetric.class);

        Window(long unresolved) {
            outstanding(unresolved);
        }

        void outstanding(long unresolved) {
            values.put(UNRESOLVED, unresolved);
            values.merge(PEAK_UNRESOLVED, unresolved, Long::max);
        }

        void increment(ServiceMetric metric) {
            values.merge(metric, 1L, Long::sum);
        }

        void finish(Outcome outcome, long nanos) {
            long micros = TimeUnit.NANOSECONDS.toMicros(nanos);
            values.merge(MIN_DURATION_US, micros, Long::min);
            values.merge(MAX_DURATION_US, micros, Long::max);
            ServiceMetric total = switch (outcome) {
                case READY -> READY_DURATION_US;
                case UNAVAILABLE -> UNAVAILABLE_DURATION_US;
                case CANCELLED -> CANCELLED_DURATION_US;
                case TIMED_OUT -> TIMED_OUT_DURATION_US;
                case INTERRUPTED -> INTERRUPTED_DURATION_US;
            };
            values.merge(total, micros, Long::sum);
            increment(band(nanos));
        }

        private static ServiceMetric band(long nanos) {
            if (nanos <= 100_000_000L) return DURATION_LE_100_MS;
            if (nanos <= 250_000_000L) return DURATION_100_TO_250_MS;
            if (nanos <= 500_000_000L) return DURATION_250_TO_500_MS;
            if (nanos <= 1_000_000_000L) return DURATION_500_TO_1000_MS;
            if (nanos <= 5_000_000_000L) return DURATION_1000_TO_5000_MS;
            if (nanos <= 10_000_000_000L) return DURATION_5000_TO_10000_MS;
            return DURATION_GT_10000_MS;
        }

        void delivery(ExportResult result, boolean interrupted, long size, long age, long elapsed) {
            boolean sent = result == ExportResult.SENT;
            increment(sent ? EXPORT_SENT : interrupted ? EXPORT_INTERRUPTED : EXPORT_FAILED);
            values.merge(sent ? SENT_OBSERVATIONS : DROPPED_OBSERVATIONS, size, Long::sum);
            values.merge(MAX_BATCH_SIZE, size, Long::max);
            values.merge(MAX_PENDING_AGE_US, TimeUnit.NANOSECONDS.toMicros(age), Long::max);
            long micros = TimeUnit.NANOSECONDS.toMicros(elapsed);
            values.merge(EXPORT_DURATION_US, micros, Long::sum);
            values.merge(MAX_EXPORT_DURATION_US, micros, Long::max);
        }

        Map<ServiceMetric, Long> snapshot() {
            return Map.copyOf(values);
        }
    }
}
