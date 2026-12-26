package com.crypto.monitor.common.metrics;

import java.io.Serializable;
import java.util.Arrays;

/**
 * Thread-safe bounded ring-buffer latency tracker reporting min, p50, p99, and max in milliseconds.
 */
public final class LatencyStats implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final int DEFAULT_CAPACITY = 4096;

    private final long[] ring;
    private int writeIndex;
    private int filled;
    private long totalCount;

    public LatencyStats() {
        this(DEFAULT_CAPACITY);
    }

    public LatencyStats(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.ring = new long[capacity];
    }

    public synchronized void record(long sampleMs) {
        ring[writeIndex] = sampleMs;
        writeIndex = (writeIndex + 1) % ring.length;
        if (filled < ring.length) {
            filled++;
        }
        totalCount++;
    }

    public synchronized Snapshot snapshot() {
        if (filled == 0) {
            return new Snapshot(0L, 0, 0L, 0L, 0L, 0L);
        }
        long[] copy = Arrays.copyOf(ring, filled);
        Arrays.sort(copy);
        return new Snapshot(
                totalCount,
                filled,
                copy[0],
                percentileNearestRank(copy, 0.50),
                percentileNearestRank(copy, 0.99),
                copy[copy.length - 1]);
    }

    public synchronized void reset() {
        writeIndex = 0;
        filled = 0;
        totalCount = 0L;
    }

    private static long percentileNearestRank(long[] sorted, double percentile) {
        int rank = (int) Math.ceil(percentile * sorted.length);
        int idx = Math.min(sorted.length - 1, Math.max(0, rank - 1));
        return sorted[idx];
    }

    public record Snapshot(
            long totalCount,
            int sampleSize,
            long minMs,
            long p50Ms,
            long p99Ms,
            long maxMs) {

        public String formatCompact() {
            if (sampleSize == 0) {
                return "n=0";
            }
            return "n=" + totalCount + ",min=" + minMs + ",p50=" + p50Ms + ",p99=" + p99Ms + ",max=" + maxMs;
        }
    }
}
