package com.crypto.monitor.common.model;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class AggTradeEventTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void supportsPojoGettersSettersAndJacksonRoundTrip() throws Exception {
        AggTradeEvent event = new AggTradeEvent();
        event.setSymbol("BTCUSDT");
        event.setAggTradeId(123456789L);
        event.setPrice(new BigDecimal("96543.2100"));
        event.setQuantity(new BigDecimal("0.01250000"));
        event.setTradeTime(1735100000123L);
        event.setBuyerIsMaker(true);
        event.setBackfilled(false);
        event.setCollectorReceiveTime(1735100000145L);

        String json = objectMapper.writeValueAsString(event);
        AggTradeEvent restored = objectMapper.readValue(json, AggTradeEvent.class);

        assertThat(restored).isEqualTo(event);
        assertThat(restored.getPrice()).isEqualByComparingTo("96543.21");
        assertThat(restored.getQuantity()).isEqualByComparingTo("0.0125");
        assertThat(restored.isBuyerIsMaker()).isTrue();
        assertThat(restored.isBackfilled()).isFalse();
    }
}
