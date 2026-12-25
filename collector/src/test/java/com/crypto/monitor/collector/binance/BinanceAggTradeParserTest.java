package com.crypto.monitor.collector.binance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.crypto.monitor.common.model.AggTradeEvent;
import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;

class BinanceAggTradeParserTest {

    private final BinanceAggTradeParser parser = new BinanceAggTradeParser();

    @Test
    void parsesSingleStreamWebSocketAggTrade() {
        String json = """
                {
                  "e": "aggTrade",
                  "E": 1735100000100,
                  "s": "btcusdt",
                  "a": 26129,
                  "p": "96543.21000000",
                  "q": "0.02500000",
                  "f": 27781,
                  "l": 27783,
                  "T": 1735100000095,
                  "m": true,
                  "M": true
                }
                """;

        AggTradeEvent event = parser.parseWebSocketMessage(json, 1735100000120L);

        assertThat(event.getSymbol()).isEqualTo("BTCUSDT");
        assertThat(event.getAggTradeId()).isEqualTo(26129L);
        assertThat(event.getPrice()).isEqualByComparingTo(new BigDecimal("96543.21"));
        assertThat(event.getQuantity()).isEqualByComparingTo(new BigDecimal("0.025"));
        assertThat(event.getTradeTime()).isEqualTo(1735100000095L);
        assertThat(event.isBuyerIsMaker()).isTrue();
        assertThat(event.isBackfilled()).isFalse();
        assertThat(event.getCollectorReceiveTime()).isEqualTo(1735100000120L);
    }

    @Test
    void parsesCombinedStreamWrapperWebSocketAggTrade() {
        String json = """
                {
                  "stream": "ethusdt@aggTrade",
                  "data": {
                    "e": "aggTrade",
                    "E": 1735100001100,
                    "s": "ETHUSDT",
                    "a": 99001,
                    "p": "3456.78",
                    "q": "1.500",
                    "f": 10,
                    "l": 11,
                    "T": 1735100001090,
                    "m": false,
                    "M": true
                  }
                }
                """;

        AggTradeEvent event = parser.parseWebSocketMessage(json, 1735100001110L);

        assertThat(event.getSymbol()).isEqualTo("ETHUSDT");
        assertThat(event.getAggTradeId()).isEqualTo(99001L);
        assertThat(event.getPrice()).isEqualByComparingTo("3456.78");
        assertThat(event.getQuantity()).isEqualByComparingTo("1.5");
        assertThat(event.isBuyerIsMaker()).isFalse();
        assertThat(event.isBackfilled()).isFalse();
    }

    @Test
    void parsesRestAggTradesArrayAsBackfilled() {
        String json = """
                [
                  {
                    "a": 26129,
                    "p": "96500.10",
                    "q": "0.15",
                    "f": 27781,
                    "l": 27781,
                    "T": 1735099990000,
                    "m": true,
                    "M": true
                  },
                  {
                    "a": 26130,
                    "p": "96501.00",
                    "q": "0.25",
                    "f": 27782,
                    "l": 27782,
                    "T": 1735099990500,
                    "m": false,
                    "M": true
                  }
                ]
                """;

        List<AggTradeEvent> events = parser.parseRestResponse(json, "btcusdt", 1735100000000L);

        assertThat(events).hasSize(2);
        assertThat(events.get(0).getSymbol()).isEqualTo("BTCUSDT");
        assertThat(events.get(0).getAggTradeId()).isEqualTo(26129L);
        assertThat(events.get(0).isBackfilled()).isTrue();
        assertThat(events.get(1).getAggTradeId()).isEqualTo(26130L);
        assertThat(events.get(1).isBackfilled()).isTrue();
    }

    @Test
    void rejectsInvalidOrNonAggTradePayloads() {
        assertThatThrownBy(() -> parser.parseWebSocketMessage("{\"e\":\"trade\",\"s\":\"BTCUSDT\"}", 1000L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("aggTrade");

        assertThatThrownBy(() -> parser.parseWebSocketMessage("{not-json", 1000L))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> parser.parseRestResponse("{}", "BTCUSDT", 1000L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("array");
    }
}
