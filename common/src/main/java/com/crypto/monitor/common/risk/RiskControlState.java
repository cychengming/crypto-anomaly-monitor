package com.crypto.monitor.common.risk;

import java.util.Locale;

/**
 * Latched account risk control states enforced across Loop 1 (pre-trade) and Loop 2 (post-trade).
 */
public final class RiskControlState {

    public static final String ACTIVE = "ACTIVE";
    public static final String REDUCE_ONLY = "REDUCE_ONLY";
    public static final String HALTED = "HALTED";

    private RiskControlState() {
    }

    public static String normalize(String state) {
        if (state == null || state.isBlank()) {
            return ACTIVE;
        }
        String upper = state.trim().toUpperCase(Locale.ROOT);
        return switch (upper) {
            case ACTIVE, REDUCE_ONLY, HALTED -> upper;
            default -> throw new IllegalArgumentException("Unsupported RiskControlState: " + state);
        };
    }

    public static int rank(String state) {
        return switch (normalize(state)) {
            case ACTIVE -> 0;
            case REDUCE_ONLY -> 1;
            case HALTED -> 2;
            default -> 0;
        };
    }

    public static String max(String first, String second) {
        return rank(first) >= rank(second) ? normalize(first) : normalize(second);
    }
}
