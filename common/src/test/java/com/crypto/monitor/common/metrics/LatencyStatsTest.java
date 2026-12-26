package com.crypto.monitor.common.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class LatencyStatsTest {

    @Test
    void computesMinP50P99AndMaxAcrossRingWrapAround() {
        LatencyStats stats = new LatencyStats(100);
        assertThat(stats.snapshot().totalCount()).isZero();
        assertThat(stats.snapshot().formatCompact()).isEqualTo("n=0");

        // Record 150 sequential values (51..150 remain in ring of 100)
        for (int i = 1; i <= 150; i++) {
            stats.record(i);
        }

        LatencyStats.Snapshot snapshot = stats.snapshot();
        assertThat(snapshot.totalCount()).isEqualTo(150L);
        assertThat(snapshot.sampleSize()).isEqualTo(100);
        assertThat(snapshot.minMs()).isEqualTo(51L);
        assertThat(snapshot.p50Ms()).isEqualTo(100L);
        assertThat(snapshot.p99Ms()).isEqualTo(149L);
        assertThat(snapshot.maxMs()).isEqualTo(150L);

        stats.reset();
        assertThat(stats.snapshot().totalCount()).isZero();
    }
}
