package com.projectgee.telemetry;

import java.util.Map;
import java.util.Optional;

/** Fixed vocabulary for version 1. Counts and population travel separately from event labels. */
public enum Observation {
    STARTED("operational", "started"),
    READY("operational", "ready"),
    UNAVAILABLE("operational", "unavailable"),
    CANCELLED("operational", "cancelled"),
    TIMED_OUT("operational", "timed_out"),
    INTERRUPTED("operational", "interrupted"),
    REPHRASED("optional", "rephrased");

    public static final int VERSION = 1;
    private final Map<String, Object> fields;

    Observation(String kind, String outcome) {
        fields = Map.of("version", VERSION, "kind", kind, "outcome", outcome);
    }

    /** Return only canonical, immutable labels. Never forward the caller's map. */
    public Map<String, Object> fields() {
        return fields;
    }

    /**
     * Decode a single label from a bounded, duplicate-free map. Exact integer version 1
     * and three keys are required. Invalid and non-consensual labels are dropped in full.
     */
    public static Optional<Observation> parse(Map<String, ?> input, boolean optedIn) {
        if (input == null || input.size() != 3) {
            return Optional.empty();
        }
        for (Observation value : values()) {
            if ((optedIn || value != REPHRASED) && value.fields.equals(input)) {
                return Optional.of(value);
            }
        }
        return Optional.empty();
    }
}
