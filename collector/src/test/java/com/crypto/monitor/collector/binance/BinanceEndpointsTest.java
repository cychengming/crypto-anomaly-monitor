package com.crypto.monitor.collector.binance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.util.List;
import org.junit.jupiter.api.Test;

class BinanceEndpointsTest {

    @Test
    void buildsSingleAndCombinedStreamAndRestUris() {
        URI single = BinanceEndpoints.aggTradeStreamUri("wss://stream.binance.com:9443/", "BTCUSDT");
        assertThat(single.toString()).isEqualTo("wss://stream.binance.com:9443/ws/btcusdt@aggTrade");

        URI combined = BinanceEndpoints.combinedAggTradeStreamUri(
                BinanceEndpoints.VISION_WS_BASE_URL,
                List.of("BTCUSDT", "ETHUSDT"));
        assertThat(combined.toString())
                .isEqualTo("wss://data-stream.binance.vision/stream?streams=btcusdt@aggTrade/ethusdt@aggTrade");

        URI rest = BinanceEndpoints.aggTradesRestUri("https://api.binance.com", "ethusdt", 50);
        assertThat(rest.toString())
                .isEqualTo("https://api.binance.com/api/v3/aggTrades?symbol=ETHUSDT&limit=50");

        URI restFromId = BinanceEndpoints.aggTradesFromIdRestUri("https://data-api.binance.vision/", "btcusdt", 12345L, 1000);
        assertThat(restFromId.toString())
                .isEqualTo("https://data-api.binance.vision/api/v3/aggTrades?symbol=BTCUSDT&fromId=12345&limit=1000");
    }

    @Test
    void rejectsInvalidInputs() {
        assertThatThrownBy(() -> BinanceEndpoints.combinedAggTradeStreamUri(
                BinanceEndpoints.PRIMARY_WS_BASE_URL,
                List.of()))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> BinanceEndpoints.aggTradesRestUri(
                BinanceEndpoints.PRIMARY_REST_BASE_URL,
                "BTCUSDT",
                0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
