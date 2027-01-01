package com.projectgee.telemetry;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.function.LongSupplier;

/**
 * Process-local attempt counts for a single population. A collector retains no attempt
 * handles or caller data. All state changes and snapshots are atomic within the collector.
 */
public final class AttemptMetrics {
    /** A service result does not establish that a browser displayed an answer. */
    public enum Population { CLIENT, SERVICE }

    /** Only observed endings are terminal. Missing results leave the start alone. */
    public enum Outcome { READY, UNAVAILABLE, CANCELLED, TIMED_OUT, INTERRUPTED }

    /** One bounded pipeline per submission. The local read is the only retryable step. */
    public enum Stage { WORKER, LOOKUP, RETRY, DRAFT, CHECK }
    public enum StageResult { OK, REJECTED, INVALID, FAILED, TIMED_OUT, STOPPED }
    public enum ModelRole { DRAFT, REVIEW }

    record Sample(StageResult result, long nanos) {}

    /** A rejected or uncertain delivery is never replayed. */
    public enum ExportResult { SENT, EMPTY, BUSY, DROPPED }

    /**
     * Called synchronously on the exporting thread, outside the counter lock.
     * The caller owns the transport and its deadline. Throw to signal a failed delivery.
     */
    @FunctionalInterface
    public interface Sink {
        void send(Snapshot batch) throws Exception;
    }

    /** Receives a service delta and its matching aggregate measurements in one callback. */
    @FunctionalInterface
    public interface ServiceSink {
        void send(Snapshot batch, Map<ServiceMetric, Long> measurements) throws Exception;
    }

    /** Immutable counts. A batch may contain a result whose start was in an earlier batch. */
    public record Snapshot(Population population, long started, long ready, long unavailable,
                           long cancelled, long timedOut, long interrupted, long rephrased) {
        public Snapshot {
            Objects.requireNonNull(population, "population");
            if (started < 0 || ready < 0 || unavailable < 0 || cancelled < 0 || timedOut < 0
                    || interrupted < 0 || rephrased < 0 || (population == Population.SERVICE && rephrased != 0)) {
                throw new IllegalArgumentException("Invalid aggregate counts");
            }
        }

        public int version() {
            return Observation.VERSION;
        }

        public long observed() {
            return ready + unavailable + cancelled + timedOut + interrupted;
        }

        /** Return only nonzero totals, keyed by the seven approved labels. */
        public Map<Observation, Long> counts() {
            Map<Observation, Long> totals = new EnumMap<>(Observation.class);
            totals.put(Observation.STARTED, started);
            totals.put(Observation.READY, ready);
            totals.put(Observation.UNAVAILABLE, unavailable);
            totals.put(Observation.CANCELLED, cancelled);
            totals.put(Observation.TIMED_OUT, timedOut);
            totals.put(Observation.INTERRUPTED, interrupted);
            totals.put(Observation.REPHRASED, rephrased);
            totals.values().removeIf(value -> value == 0);
            return Map.copyOf(totals);
        }

        private boolean isEmpty() {
            return started == 0 && observed() == 0 && rephrased == 0;
        }
    }

    /** The caller shares one handle across every retry and callback for a submission. */
    public final class Attempt {
        private final long startedAt;
        private Outcome ending;
        private EnumMap<Stage, Sample> stages;
        private EnumMap<ModelRole, OptionalInt> charges;

        private Attempt(long startedAt) {
            this.startedAt = startedAt;
        }

        /** Hold at most one measurement per step. Publish only with the winning ending. */
        public boolean recordStage(Stage stage, StageResult result, long elapsedNanos) {
            synchronized (lock) {
                if (population != Population.SERVICE || ending != null || stage == null
                        || result == null || elapsedNanos < 0) return false;
                if (stages == null) stages = new EnumMap<>(Stage.class);
                return stages.putIfAbsent(stage, new Sample(result, elapsedNanos)) == null;
            }
        }

        /** Called by a trusted model adapter. An empty amount means the charge is unknown. */
        public boolean recordModelCall(ModelRole role, OptionalInt costMicroUsd) {
            synchronized (lock) {
                if (population != Population.SERVICE || ending != null || role == null
                        || costMicroUsd == null || costMicroUsd.orElse(0) < 0) return false;
                if (charges == null) charges = new EnumMap<>(ModelRole.class);
                return charges.putIfAbsent(role, costMicroUsd) == null;
            }
        }

        /**
         * Return true for the first non-null observed ending, false for duplicates or
         * absent results. A late response cannot replace a previous cancellation.
         */
        public boolean finish(Outcome outcome) {
            synchronized (lock) {
                if (outcome == null) {
                    return false;
                }
                if (ending != null) {
                    increment(ending == outcome
                            ? ServiceMetric.DUPLICATE_ENDINGS : ServiceMetric.CONFLICTING_ENDINGS);
                    return false;
                }
                if (population == Population.SERVICE) {
                    long elapsed = observationTime() - startedAt;
                    outstanding(unresolved - 1);
                    operations.finish(outcome, elapsed);
                    window.finish(outcome, elapsed);
                    if (stages != null) {
                        stages.forEach(operations::stage);
                        stages.forEach(window::stage);
                        stages = null;
                    }
                    if (charges != null) {
                        charges.forEach(operations::modelCall);
                        charges.forEach(window::modelCall);
                        charges = null;
                    }
                }
                ending = outcome;
                lifetime.finish(outcome);
                pending.finish(outcome);
                return true;
            }
        }
    }

    private static final class Counts {
        private long started;
        // Enum positions are private to this collector. Snapshots use named outcomes.
        private final long[] endings = new long[Outcome.values().length];
        private long rephrased;

        private void finish(Outcome outcome) {
            endings[outcome.ordinal()]++;
        }

        private Snapshot snapshot(Population population) {
            return new Snapshot(population, started, endings[Outcome.READY.ordinal()],
                    endings[Outcome.UNAVAILABLE.ordinal()], endings[Outcome.CANCELLED.ordinal()],
                    endings[Outcome.TIMED_OUT.ordinal()], endings[Outcome.INTERRUPTED.ordinal()], rephrased);
        }
    }

    private final Population population;
    private final Object lock = new Object();
    private final Counts lifetime = new Counts();
    private Counts pending = new Counts();
    private boolean exporting;
    private final LongSupplier nanoTime;
    private final ServiceMetric.Window operations;
    private ServiceMetric.Window window;
    private long unresolved;
    private long pendingSince;
    private boolean pendingEmpty = true;

    /** Create one collector per population. A null population is a configuration error. */
    public AttemptMetrics(Population population) {
        this(population, System::nanoTime);
    }

    AttemptMetrics(Population population, LongSupplier nanoTime) {
        this.population = Objects.requireNonNull(population, "population");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        operations = population == Population.SERVICE ? new ServiceMetric.Window(0) : null;
        window = population == Population.SERVICE ? new ServiceMetric.Window(0) : null;
    }

    private long observationTime() {
        long now = nanoTime.getAsLong();
        if (pendingEmpty) {
            pendingSince = now;
            pendingEmpty = false;
        }
        return now;
    }

    private void outstanding(long count) {
        unresolved = count;
        operations.outstanding(count);
        window.outstanding(count);
    }

    private void increment(ServiceMetric metric) {
        if (population == Population.SERVICE) {
            operations.increment(metric);
            window.increment(metric);
        }
    }

    /** Count a submission before validation, routing or remote work. Performs no I/O. */
    public Attempt start() {
        synchronized (lock) {
            long startedAt = 0;
            if (population == Population.SERVICE) {
                startedAt = observationTime();
                outstanding(unresolved + 1);
            }
            lifetime.started++;
            pending.started++;
            return new Attempt(startedAt);
        }
    }

    /** Record a deliberate client wording change only with explicit opt-in. */
    public boolean recordRephrase(boolean optedIn) {
        if (!optedIn || population != Population.CLIENT) {
            return false;
        }
        synchronized (lock) {
            lifetime.rephrased++;
            pending.rephrased++;
            return true;
        }
    }

    /** Read lifetime totals for this collector, including pending and dropped counts. */
    public Snapshot snapshot() {
        synchronized (lock) {
            return lifetime.snapshot(population);
        }
    }

    /** Immutable, sparse lifetime readings. Clients collect no service measurements. */
    public Map<ServiceMetric, Long> serviceMetrics() {
        synchronized (lock) {
            return population == Population.SERVICE ? operations.snapshot() : Map.of();
        }
    }

    /** Record a refused flush submission without retaining a task or an exception. */
    public void recordScheduleRejection() {
        synchronized (lock) {
            increment(ServiceMetric.SCHEDULE_REJECTED);
        }
    }

    /**
     * Send a non-empty delta at most once. Schedule this on a separate worker.
     * Concurrent exports return BUSY. A failure discards only the detached batch,
     * preserving new counts. A null sink fails before any counters are detached.
     */
    public ExportResult exportTo(Sink sink) {
        Objects.requireNonNull(sink, "sink");
        return export((batch, ignored) -> sink.send(batch));
    }

    /**
     * Use instead of exportTo for a service worker. Delivery statistics travel with the
     * next nonempty batch, so observing an export can never trigger another export.
     */
    public ExportResult exportServiceTo(ServiceSink sink) {
        Objects.requireNonNull(sink, "sink");
        if (population != Population.SERVICE) {
            throw new IllegalStateException("Service collector required");
        }
        return export(sink);
    }

    private ExportResult export(ServiceSink sink) {
        Snapshot batch;
        ServiceMetric.Window detached;
        long before = 0;
        long age = 0;
        synchronized (lock) {
            if (exporting) {
                increment(ServiceMetric.EXPORT_BUSY);
                return ExportResult.BUSY;
            }
            batch = pending.snapshot(population);
            if (batch.isEmpty()) {
                increment(ServiceMetric.EXPORT_EMPTY);
                return ExportResult.EMPTY;
            }
            detached = window;
            if (population == Population.SERVICE) {
                before = nanoTime.getAsLong();
                age = before - pendingSince;
                window = new ServiceMetric.Window(unresolved);
                pendingEmpty = true;
            }
            pending = new Counts();
            exporting = true;
        }
        ExportResult result = ExportResult.DROPPED;
        boolean interrupted = false;
        try {
            sink.send(batch, detached == null ? Map.of() : detached.snapshot());
            result = ExportResult.SENT;
        } catch (InterruptedException failure) {
            interrupted = true;
            Thread.currentThread().interrupt();
        } catch (Exception failure) {
            // Delivery may already have happened. Never log a transport payload.
        } finally {
            long elapsed = population == Population.SERVICE ? nanoTime.getAsLong() - before : 0;
            synchronized (lock) {
                exporting = false;
                if (population == Population.SERVICE) {
                    long size = batch.started() + batch.observed();
                    operations.delivery(result, interrupted, size, age, elapsed);
                    window.delivery(result, interrupted, size, age, elapsed);
                }
            }
        }
        return result;
    }
}
