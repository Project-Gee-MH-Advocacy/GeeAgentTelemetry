package com.projectgee.telemetry;

import com.projectgee.telemetry.AttemptMetrics.ExportResult;
import com.projectgee.telemetry.AttemptMetrics.Outcome;
import com.projectgee.telemetry.AttemptMetrics.Population;

import java.io.IOException;
import java.util.EnumSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static com.projectgee.telemetry.ServiceMetric.*;

/** A controllable monotonic clock keeps timing, bucket edges and export races reproducible. */
final class ServiceMetricTest {
    private ServiceMetricTest() {}

    static void run() {
        clientIsolation();
        durationBands();
        serviceWindows();
    }

    private static void clientIsolation() {
        var client = new AttemptMetrics(Population.CLIENT, () -> { throw new AssertionError("client clock"); });
        var attempt = client.start();
        assert attempt.finish(Outcome.READY);
        assert !attempt.finish(Outcome.UNAVAILABLE);
        assert !client.recordRephrase(false);
        client.recordScheduleRejection();
        try {
            client.exportServiceTo((batch, readings) -> { throw new AssertionError("client service export"); });
            throw new AssertionError("accepted client");
        } catch (IllegalStateException expected) {
            assert client.exportTo(batch -> {
                assert batch.started() == 1 && batch.ready() == 1 && batch.rephrased() == 0;
            }) == ExportResult.SENT;
        }
        assert client.serviceMetrics().isEmpty();
    }

    private static void durationBands() {
        var clock = new AtomicLong(Long.MAX_VALUE - 1);
        var metrics = new AttemptMetrics(Population.SERVICE, clock::get);
        long[] edgesMs = {100, 250, 500, 1000, 5000, 10000};
        ServiceMetric[] bands = {DURATION_LE_100_MS, DURATION_100_TO_250_MS, DURATION_250_TO_500_MS,
                DURATION_500_TO_1000_MS, DURATION_1000_TO_5000_MS, DURATION_5000_TO_10000_MS,
                DURATION_GT_10000_MS};
        for (int i = 0; i < edgesMs.length; i++) {
            for (int extra = 0; extra <= 1; extra++) {
                var attempt = metrics.start();
                clock.addAndGet(edgesMs[i] * 1_000_000 + extra);
                assert attempt.finish(Outcome.READY);
                ServiceMetric band = bands[i + extra];
                assert metrics.exportServiceTo((batch, readings) -> {
                    assert readings.get(band) == 1;
                    for (var other : bands) assert other == band || !readings.containsKey(other);
                }) == ExportResult.SENT;
            }
        }
        assert metrics.serviceMetrics().get(MIN_DURATION_US) == 100_000;
        assert metrics.serviceMetrics().get(MAX_DURATION_US) == 10_000_000;
        assert metrics.serviceMetrics().get(READY_DURATION_US) == 33_700_000;
    }

    private static void serviceWindows() {
        var clock = new AtomicLong();
        var metrics = new AttemptMetrics(Population.SERVICE, clock::get);
        var seen = EnumSet.noneOf(ServiceMetric.class);
        assert metrics.serviceMetrics().equals(Map.of(UNRESOLVED, 0L, PEAK_UNRESOLVED, 0L));
        var first = metrics.start();
        var second = metrics.start();
        assert !first.finish(null);
        clock.addAndGet(12_000);
        try {
            metrics.exportServiceTo(null);
            throw new AssertionError("null sink");
        } catch (NullPointerException expected) {
            assert metrics.snapshot().started() == 2;
        }
        assert metrics.exportServiceTo((batch, readings) -> {
            assert batch.started() == 2 && batch.observed() == 0;
            assert readings.equals(Map.of(UNRESOLVED, 2L, PEAK_UNRESOLVED, 2L));
            try {
                readings.clear();
                throw new AssertionError("mutable measurements");
            } catch (UnsupportedOperationException expected) {
                seen.addAll(readings.keySet());
            }
            clock.addAndGet(8_000);
            assert first.finish(Outcome.READY);
            assert !first.finish(Outcome.READY);
            assert !first.finish(Outcome.TIMED_OUT);
            assert metrics.exportTo(ignored -> { throw new AssertionError("overlap"); }) == ExportResult.BUSY;
        }) == ExportResult.SENT;
        var saved = metrics.serviceMetrics();
        assert second.finish(Outcome.CANCELLED);
        assert saved.get(UNRESOLVED) == 1;
        assert metrics.exportServiceTo((batch, readings) -> {
            seen.addAll(readings.keySet());
            assert batch.started() == 0 && batch.observed() == 2;
            assert readings.get(UNRESOLVED) == 0 && readings.get(PEAK_UNRESOLVED) == 2;
            assert readings.get(DUPLICATE_ENDINGS) == 1 && readings.get(CONFLICTING_ENDINGS) == 1;
            assert readings.get(READY_DURATION_US) == 20 && readings.get(CANCELLED_DURATION_US) == 20;
            assert readings.get(DURATION_LE_100_MS) == 2 && readings.get(EXPORT_BUSY) == 1;
            assert readings.get(EXPORT_SENT) == 1 && readings.get(SENT_OBSERVATIONS) == 2;
            assert readings.get(MAX_BATCH_SIZE) == 2 && readings.get(MAX_PENDING_AGE_US) == 12;
            assert readings.get(EXPORT_DURATION_US) == 8 && readings.get(MAX_EXPORT_DURATION_US) == 8;
            throw new IOException("synthetic failure");
        }) == ExportResult.DROPPED;
        assert metrics.exportServiceTo((batch, readings) -> { throw new AssertionError("replay"); })
                == ExportResult.EMPTY;
        metrics.recordScheduleRejection();
        var interrupted = metrics.start();
        assert interrupted.finish(Outcome.INTERRUPTED);
        assert metrics.exportServiceTo((batch, readings) -> {
            seen.addAll(readings.keySet());
            assert batch.started() == 1 && batch.interrupted() == 1 && batch.ready() == 0;
            assert readings.get(MIN_DURATION_US) == 0 && readings.get(INTERRUPTED_DURATION_US) == 0;
            assert readings.get(PEAK_UNRESOLVED) == 1 && !readings.containsKey(READY_DURATION_US);
            assert readings.get(EXPORT_EMPTY) == 1 && readings.get(SCHEDULE_REJECTED) == 1;
            assert readings.get(EXPORT_FAILED) == 1 && readings.get(DROPPED_OBSERVATIONS) == 2;
            assert !readings.containsKey(EXPORT_SENT);
            throw new InterruptedException();
        }) == ExportResult.DROPPED;
        assert Thread.interrupted();
        for (long ms : new long[] {250, 500, 1000, 5000, 10000, 10001}) {
            var attempt = metrics.start();
            clock.addAndGet(ms * 1_000_000);
            assert attempt.finish(ms > 5000 ? Outcome.TIMED_OUT : Outcome.UNAVAILABLE);
        }
        assert metrics.exportServiceTo((batch, readings) -> {
            seen.addAll(readings.keySet());
            assert batch.started() == 6 && batch.observed() == 6;
            assert readings.get(EXPORT_INTERRUPTED) == 1 && readings.get(DROPPED_OBSERVATIONS) == 2;
            assert !readings.containsKey(EXPORT_FAILED);
            assert readings.get(UNAVAILABLE_DURATION_US) == 6_750_000;
            assert readings.get(TIMED_OUT_DURATION_US) == 20_001_000;
        }) == ExportResult.SENT;
        assert metrics.serviceMetrics().get(DROPPED_OBSERVATIONS) == 4;
        assert metrics.serviceMetrics().get(SENT_OBSERVATIONS) == 14;
        assert metrics.serviceMetrics().get(MAX_BATCH_SIZE) == 12;
        assert metrics.snapshot().observed() == 9 && metrics.snapshot().started() == 9;
        assert seen.equals(EnumSet.allOf(ServiceMetric.class));
        assert seen.size() == 30;
    }
}
