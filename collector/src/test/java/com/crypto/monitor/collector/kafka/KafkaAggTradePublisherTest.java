package com.crypto.monitor.collector.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

class KafkaAggTradePublisherTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void publishesSymbolKeyedJsonRecordAndTracksCallbacks() throws Exception {
        MockProducer<String, String> mockProducer = new MockProducer<>(
                false, null, new StringSerializer(), new StringSerializer());

        AggTradeEvent event = new AggTradeEvent(
                "BTCUSDT",
                4181904806L,
                new BigDecimal("49793.07"),
                new BigDecimal("0.0502"),
                1798182975522L,
                false,
                false,
                1798182975600L);

        try (KafkaAggTradePublisher publisher = new KafkaAggTradePublisher(mockProducer, "agg-trades")) {
            publisher.publish(event);
            assertThat(mockProducer.history()).hasSize(1);

            ProducerRecord<String, String> record = mockProducer.history().get(0);
            assertThat(record.topic()).isEqualTo("agg-trades");
            assertThat(record.key()).isEqualTo("BTCUSDT");
            assertThat(objectMapper.readValue(record.value(), AggTradeEvent.class)).isEqualTo(event);

            mockProducer.completeNext();
            assertThat(publisher.getSentCount()).isEqualTo(1L);
            assertThat(publisher.getFailedCount()).isEqualTo(0L);

            publisher.publish(event);
            mockProducer.errorNext(new RuntimeException("broker down"));
            assertThat(publisher.getFailedCount()).isEqualTo(1L);
        }

        assertThat(mockProducer.flushed()).isTrue();
        assertThat(mockProducer.closed()).isTrue();
    }
}
