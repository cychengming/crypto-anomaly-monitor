package com.crypto.monitor.common.model;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class PipelineHealthEventTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void lateEventFactoryAndJacksonRoundTripPreserveFields() throws Exception {
        PipelineHealthEvent event = PipelineHealthEvent.lateEvent(
                "BTCUSDT",
                "flink-job",
                1735100060000L,
                1L,
                12500L);

        assertThat(event.getSymbol()).isEqualTo("BTCUSDT");
        assertThat(event.getEventType()).isEqualTo("LATE_EVENT");
        assertThat(event.getSource()).isEqualTo("flink-job");
        assertThat(event.getLateCount()).isEqualTo(1L);
        assertThat(event.getStaleMs()).isEqualTo(12500L);
        assertThat(event.getGapFromId()).isNull();

        String json = objectMapper.writeValueAsString(event);
        PipelineHealthEvent restored = objectMapper.readValue(json, PipelineHealthEvent.class);
        assertThat(restored).isEqualTo(event);
    }
}
