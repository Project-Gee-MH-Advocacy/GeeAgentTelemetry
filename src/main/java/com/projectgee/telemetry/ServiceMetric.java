package com.projectgee.telemetry;

import com.projectgee.telemetry.AttemptMetrics.ExportResult;
import com.projectgee.telemetry.AttemptMetrics.ModelRole;
import com.projectgee.telemetry.AttemptMetrics.Outcome;
import com.projectgee.telemetry.AttemptMetrics.Sample;
import com.projectgee.telemetry.AttemptMetrics.Stage;
import com.projectgee.telemetry.AttemptMetrics.StageResult;

import java.util.EnumMap;
import java.util.Map;
import java.util.OptionalInt;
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
    EXPORT_DURATION_US, MAX_EXPORT_DURATION_US, MAX_BATCH_SIZE, MAX_PENDING_AGE_US,
    WORKER_STARTS, WORKER_QUEUE_US, WORKER_REJECTED,
    LOOKUP_SAMPLES, LOOKUP_DURATION_US, LOOKUP_REJECTED, LOOKUP_ERRORS,
    DRAFT_SAMPLES, DRAFT_DURATION_US, MAX_DRAFT_DURATION_US, DRAFT_INVALID, DRAFT_ERRORS,
    CHECK_SAMPLES, CHECK_DURATION_US, CHECK_REJECTED, CHECK_INVALID_PROOF, CHECK_ERRORS,
    LOOKUP_RETRIES, LOOKUP_TIMEOUTS, DRAFT_TIMEOUTS, CHECK_TIMEOUTS,
    DRAFT_MODEL_CALLS, REVIEW_MODEL_CALLS, MODEL_COST_MICRO_USD;

    /** Guarded by the collector lock. No unbounded keys, samples or request references. */
    static final class Window {
        private final EnumMap<ServiceMetric, Long> values = new EnumMap<>(ServiceMetric.class);
        private boolean missingCharge;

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

        void stage(Stage stage, Sample sample) {
            long micros = TimeUnit.NANOSECONDS.toMicros(sample.nanos());
            StageResult result = sample.result();
            // Only a worker that actually started has a queue duration.
            if (stage == Stage.WORKER && result != StageResult.OK) {
                if (result == StageResult.REJECTED) increment(WORKER_REJECTED);
                return;
            }
            ServiceMetric duration = switch (stage) {
                case WORKER -> {
                    increment(WORKER_STARTS);
                    yield WORKER_QUEUE_US;
                }
                case LOOKUP, RETRY -> {
                    increment(LOOKUP_SAMPLES);
                    if (stage == Stage.RETRY) increment(LOOKUP_RETRIES);
                    if (result == StageResult.INVALID || result == StageResult.REJECTED) increment(LOOKUP_REJECTED);
                    if (result == StageResult.FAILED) increment(LOOKUP_ERRORS);
                    if (result == StageResult.TIMED_OUT) increment(LOOKUP_TIMEOUTS);
                    yield LOOKUP_DURATION_US;
                }
                case DRAFT -> {
                    increment(DRAFT_SAMPLES);
                    values.merge(MAX_DRAFT_DURATION_US, micros, Long::max);
                    if (result == StageResult.INVALID) increment(DRAFT_INVALID);
                    if (result == StageResult.FAILED) increment(DRAFT_ERRORS);
                    if (result == StageResult.TIMED_OUT) increment(DRAFT_TIMEOUTS);
                    yield DRAFT_DURATION_US;
                }
                case CHECK -> {
                    increment(CHECK_SAMPLES);
                    if (result == StageResult.REJECTED) increment(CHECK_REJECTED);
                    if (result == StageResult.INVALID) increment(CHECK_INVALID_PROOF);
                    if (result == StageResult.FAILED) increment(CHECK_ERRORS);
                    if (result == StageResult.TIMED_OUT) increment(CHECK_TIMEOUTS);
                    yield CHECK_DURATION_US;
                }
            };
            values.merge(duration, micros, Long::sum);
        }

        void modelCall(ModelRole role, OptionalInt cost) {
            increment(role == ModelRole.DRAFT ? DRAFT_MODEL_CALLS : REVIEW_MODEL_CALLS);
            if (cost.isEmpty()) {
                // A partial amount would understate the cost of this window.
                missingCharge = true;
                values.remove(MODEL_COST_MICRO_USD);
            } else if (!missingCharge) {
                values.merge(MODEL_COST_MICRO_USD, (long) cost.getAsInt(), Long::sum);
            }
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
