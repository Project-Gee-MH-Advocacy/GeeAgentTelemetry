package com.projectgee.telemetry;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Process-local attempt counts for a single population. A collector retains no attempt
 * handles or caller data. All state changes and snapshots are atomic within the collector.
 */
public final class AttemptMetrics {
    /** A service result does not establish that a browser displayed an answer. */
    public enum Population { CLIENT, SERVICE }

    /** Only observed endings are terminal. Missing results leave the start alone. */
    public enum Outcome { READY, UNAVAILABLE, CANCELLED, TIMED_OUT, INTERRUPTED }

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
        private boolean finished;

        private Attempt() {}

        /**
         * Return true for the first non-null observed ending, false for duplicates or
         * absent results. A late response cannot replace a previous cancellation.
         */
        public boolean finish(Outcome outcome) {
            synchronized (lock) {
                if (finished || outcome == null) {
                    return false;
                }
                finished = true;
                lifetime.finish(outcome);
                pending.finish(outcome);
                return true;
            }
        }
    }

    private static final class Counts {
        private long started;
        private long ready;
        private long unavailable;
        private long cancelled;
        private long timedOut;
        private long interrupted;
        private long rephrased;

        private void finish(Outcome outcome) {
            switch (outcome) {
                case READY -> ready++;
                case UNAVAILABLE -> unavailable++;
                case CANCELLED -> cancelled++;
                case TIMED_OUT -> timedOut++;
                case INTERRUPTED -> interrupted++;
            }
        }

        private Snapshot snapshot(Population population) {
            return new Snapshot(population, started, ready, unavailable,
                    cancelled, timedOut, interrupted, rephrased);
        }
    }

    private final Population population;
    private final Object lock = new Object();
    private final Counts lifetime = new Counts();
    private Counts pending = new Counts();
    private final AtomicBoolean exporting = new AtomicBoolean();

    /** Create one collector per population. A null population is a configuration error. */
    public AttemptMetrics(Population population) {
        this.population = Objects.requireNonNull(population, "population");
    }

    /** Count a submission before validation, routing or remote work. Performs no I/O. */
    public Attempt start() {
        synchronized (lock) {
            lifetime.started++;
            pending.started++;
            return new Attempt();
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

    /**
     * Send a non-empty delta at most once. Schedule this on a separate worker.
     * Concurrent exports return BUSY. A failure discards only the detached batch,
     * preserving new counts. A null sink fails before any counters are detached.
     */
    public ExportResult exportTo(Sink sink) {
        Objects.requireNonNull(sink, "sink");
        if (!exporting.compareAndSet(false, true)) {
            return ExportResult.BUSY;
        }
        try {
            Snapshot batch;
            synchronized (lock) {
                batch = pending.snapshot(population);
                if (batch.isEmpty()) {
                    return ExportResult.EMPTY;
                }
                pending = new Counts();
            }
            try {
                sink.send(batch);
                return ExportResult.SENT;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return ExportResult.DROPPED;
            } catch (Exception failure) {
                // Delivery may already have happened. Never log a transport payload.
                return ExportResult.DROPPED;
            }
        } finally {
            exporting.set(false);
        }
    }
}
