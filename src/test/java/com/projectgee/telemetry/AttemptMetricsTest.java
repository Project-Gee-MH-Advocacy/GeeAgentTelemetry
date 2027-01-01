package com.projectgee.telemetry;

import com.projectgee.telemetry.AttemptMetrics.Attempt;
import com.projectgee.telemetry.AttemptMetrics.ExportResult;
import com.projectgee.telemetry.AttemptMetrics.Outcome;
import com.projectgee.telemetry.AttemptMetrics.Population;
import com.projectgee.telemetry.AttemptMetrics.Snapshot;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public final class AttemptMetricsTest {
    private static final int TEST_TIMEOUT_SECONDS = 5;

    private AttemptMetricsTest() {}

    public static void main(String[] args) throws Exception {
        closedPopulation();
        invalidTotals();
        rephraseOnly();
        firstEndingWins();
        clientAndServiceStaySeparate();
        fieldBoundary();
        concurrentEndings();
        exporterIsolation();
        interruptedExport();
        ServiceMetricTest.run();
        System.out.println("GeeAgentTelemetry checks passed");
    }

    private static void closedPopulation() {
        var client = new AttemptMetrics(Population.CLIENT);
        check(client.snapshot().counts().isEmpty(), "zero observations");
        for (int i = 0; i < 7; i++) {
            client.start().finish(Outcome.READY);
        }
        client.start().finish(Outcome.UNAVAILABLE);
        client.start().finish(Outcome.CANCELLED);
        client.start().finish(Outcome.TIMED_OUT);
        client.start().finish(Outcome.INTERRUPTED);
        client.start();
        check(!client.recordRephrase(false), "default denies optional count");
        check(client.recordRephrase(true), "explicit opt-in");
        Snapshot totals = client.snapshot();
        check(totals.equals(new Snapshot(Population.CLIENT, 12, 7, 1, 1, 1, 1, 1)), "closed run");
        check(totals.observed() == 11 && totals.version() == 1, "unknown stays unknown");
        check(totals.counts().size() == 7, "seven categories");
        check(client.exportTo(batch -> check(totals.equals(batch), "delta")) == ExportResult.SENT, "sent");
        check(client.snapshot().equals(totals), "export preserves lifetime");
        check(client.exportTo(batch -> fail("empty export")) == ExportResult.EMPTY, "empty");
    }

    private static void invalidTotals() {
        for (int i = 0; i < 8; i++) {
            long[] values = new long[7];
            if (i == 7) values[6] = 1;
            else values[i] = -1;
            try {
                new Snapshot(i == 7 ? Population.SERVICE : Population.CLIENT, values[0],
                        values[1], values[2], values[3], values[4], values[5], values[6]);
                fail("Invalid aggregate accepted at " + i);
            } catch (IllegalArgumentException expected) {
                check(expected.getMessage().equals("Invalid aggregate counts"), "reason");
            }
        }
    }

    private static void rephraseOnly() {
        var client = new AttemptMetrics(Population.CLIENT);
        check(client.recordRephrase(true), "explicit rephrase");
        check(client.exportTo(batch -> check(batch.counts().equals(Map.of(Observation.REPHRASED, 1L)),
                "rephrase without an attempt")) == ExportResult.SENT, "rephrase exported");
        check(client.exportTo(batch -> fail("duplicate rephrase")) == ExportResult.EMPTY, "drained");
    }

    private static void firstEndingWins() {
        for (Outcome winner : Outcome.values()) {
            var metrics = new AttemptMetrics(Population.SERVICE);
            Attempt attempt = metrics.start();
            check(metrics.snapshot().started() == 1, "start precedes validation");
            check(!attempt.finish(null), "missing result");
            check(attempt.finish(winner), "first ending");
            for (Outcome late : Outcome.values()) {
                check(!attempt.finish(late), "late result");
            }
            check(metrics.snapshot().counts().equals(Map.of(Observation.STARTED, 1L,
                    Observation.valueOf(winner.name()), 1L)), "one terminal result");
        }
    }

    private static void clientAndServiceStaySeparate() {
        var client = new AttemptMetrics(Population.CLIENT);
        var service = new AttemptMetrics(Population.SERVICE);
        client.start().finish(Outcome.READY);
        Attempt send = client.start();
        Attempt server = service.start();
        send.finish(Outcome.CANCELLED);
        server.finish(Outcome.READY);
        check(!send.finish(Outcome.READY), "discard after clear");
        check(!service.recordRephrase(true), "no optional counts on the service");
        check(client.snapshot().equals(new Snapshot(Population.CLIENT, 2, 1, 0, 1, 0, 0, 0)), "client");
        check(service.snapshot().equals(new Snapshot(Population.SERVICE, 1, 1, 0, 0, 0, 0, 0)), "service");
    }

    private static void fieldBoundary() {
        for (Observation value : Observation.values()) {
            var fields = value.fields();
            check(fields.keySet().equals(Set.of("version", "kind", "outcome")), "approved labels");
            check(Observation.parse(fields, true).orElseThrow() == value, "round trip");
        }
        check(Observation.parse(Observation.REPHRASED.fields(), false).isEmpty(), "consent");
        check(Observation.parse(null, true).isEmpty(), "null payload");
        reject(Map.of("version", 1, "kind", "operational", "outcome", "ready", "topic", 12));
        reject(Map.of("version", 1, "kind", "operational", "outcome", "READY"));
        reject(Map.of("version", 1, "kind", "optional", "outcome", "started"));
        reject(Map.of("version", 1.0, "kind", "operational", "outcome", "ready"));
        reject(Map.of("version", 2, "kind", "operational", "outcome", "ready"));
        reject(Map.of("version", 1, "kind", "operational"));
    }

    private static void reject(Map<String, ?> fields) {
        check(Observation.parse(fields, true).isEmpty(), "invalid event accepted");
    }

    private static void concurrentEndings() throws Exception {
        var metrics = new AttemptMetrics(Population.SERVICE);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 50; i++) {
                var start = new CyclicBarrier(2);
                Attempt attempt = metrics.start();
                Future<Boolean> ready = pool.submit(() -> {
                    start.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    return attempt.finish(Outcome.READY);
                });
                Future<Boolean> timeout = pool.submit(() -> {
                    start.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    return attempt.finish(Outcome.TIMED_OUT);
                });
                check(result(ready) ^ result(timeout), "expected exactly one winner");
            }
            check(metrics.snapshot().observed() == 50 && metrics.snapshot().started() == 50, "race counts");
            check(metrics.serviceMetrics().get(ServiceMetric.CONFLICTING_ENDINGS) == 50, "one loser per race");
            check(metrics.serviceMetrics().get(ServiceMetric.UNRESOLVED) == 0, "no double finish");
        } finally {
            pool.shutdownNow();
        }
    }

    private static void exporterIsolation() throws Exception {
        var metrics = new AttemptMetrics(Population.SERVICE);
        Attempt pending = metrics.start();
        var detached = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ExportResult> first = pool.submit(() -> metrics.exportTo(batch -> {
                check(batch.counts().equals(Map.of(Observation.STARTED, 1L)), "start-only batch");
                detached.countDown();
                check(release.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS), "blocked export");
                throw new IOException("Synthetic uncertain delivery");
            }));
            check(detached.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS), "export started");
            check(metrics.exportTo(batch -> fail("overlap")) == ExportResult.BUSY, "busy");
            check(result(pool.submit(() -> pending.finish(Outcome.READY))), "finish while exporting");
            release.countDown();
            check(result(first) == ExportResult.DROPPED, "failed batch");
            check(metrics.exportServiceTo((batch, readings) -> {
                check(batch.counts().equals(Map.of(Observation.READY, 1L)), "do not replay start");
                check(readings.get(ServiceMetric.EXPORT_BUSY) == 1, "overlap measured");
                check(readings.get(ServiceMetric.EXPORT_FAILED) == 1, "failed batch measured");
                check(readings.get(ServiceMetric.DROPPED_OBSERVATIONS) == 1, "only detached start lost");
                check(readings.get(ServiceMetric.UNRESOLVED) == 0, "finish while sending");
                check(readings.get(ServiceMetric.PEAK_UNRESOLVED) == 1, "carry unresolved across batches");
            }) == ExportResult.SENT, "new counts survive");
            check(metrics.snapshot().started() == 1 && metrics.snapshot().observed() == 1, "lifetime totals");
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private static void interruptedExport() {
        var metrics = new AttemptMetrics(Population.CLIENT);
        metrics.start();
        ExportResult result = metrics.exportTo(batch -> {
            throw new InterruptedException();
        });
        check(Thread.interrupted(), "interrupt status restored");
        check(result == ExportResult.DROPPED, "interrupted export");
        check(metrics.exportTo(batch -> fail("replayed")) == ExportResult.EMPTY, "no replay");
    }

    private static <T> T result(Future<T> future) throws Exception {
        return future.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            fail(message);
        }
    }

    private static void fail(String message) {
        throw new AssertionError(message);
    }
}
