package com.crypto.monitor.risk;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Provides live symbol mark prices for synchronous pre-trade checks and simulated fills.
 */
@FunctionalInterface
public interface MarkPriceProvider {

    record MarkQuote(String symbol, BigDecimal price, long eventTime, boolean stale) {
    }

    Optional<MarkQuote> getLatestMark(String symbol, long nowMs);
}
