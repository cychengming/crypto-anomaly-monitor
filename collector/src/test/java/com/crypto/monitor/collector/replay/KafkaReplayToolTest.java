package com.crypto.monitor.collector.replay;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.collector.replay.KafkaReplayTool.Options;
import com.crypto.monitor.collector.replay.KafkaReplayTool.ReplayRecord;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class KafkaReplayToolTest {

    @Test
    void parsesOptionsAndSpeedVariants() {
        Options fiftyX = Options.fromArgs(new String[]{
                "--kafka-bootstrap=kafka:29092",
                "--source-topic=agg-trades",
                "--target-topic=agg-trades-replay",
                "--speed=50x",
                "--max-records=5000",
                "--symbols=btcusdt,ethusdt"
        });
        assertThat(fiftyX.kafkaBootstrap()).isEqualTo("kafka:29092");
        assertThat(fiftyX.speedMultiplier()).isEqualTo(50.0);
        assertThat(fiftyX.maxRecords()).isEqualTo(5000L);
        assertThat(fiftyX.symbolFilter()).containsExactlyInAnyOrder("BTCUSDT", "ETHUSDT");

        Options maxSpeed = Options.fromArgs(new String[]{"--speed=max"});
        assertThat(Double.isInfinite(maxSpeed.speedMultiplier())).isTrue();
    }

    @Test
    void sortsByEventTimeFiltersSymbolsAndComputesBoundedPacing() {
        List<ReplayRecord> unsorted = List.of(
                new ReplayRecord("ETHUSDT", 2000L, 10L, "{}"),
                new ReplayRecord("BTCUSDT", 1000L, 2L, "{}"),
                new ReplayRecord("SOLUSDT", 1500L, 5L, "{}"),
                new ReplayRecord("BTCUSDT", 1000L, 1L, "{}"));

        List<ReplayRecord> result = KafkaReplayTool.sortAndFilter(unsorted, Set.of("BTCUSDT", "ETHUSDT"), 10L);
        assertThat(result).extracting(ReplayRecord::aggTradeId).containsExactly(1L, 2L, 10L);

        assertThat(KafkaReplayTool.computeSleepMillis(1000L, 2000L, Double.POSITIVE_INFINITY, 2000L)).isZero();
        assertThat(KafkaReplayTool.computeSleepMillis(1000L, 2000L, 50.0, 2000L)).isEqualTo(20L);
        assertThat(KafkaReplayTool.computeSleepMillis(1000L, 500_000L, 10.0, 2000L)).isEqualTo(2000L);
    }
}
