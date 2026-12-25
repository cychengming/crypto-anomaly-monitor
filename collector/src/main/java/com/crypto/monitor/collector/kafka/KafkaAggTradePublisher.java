package com.crypto.monitor.collector.kafka;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes normalized {@link AggTradeEvent} records keyed by symbol to Kafka with idempotent producer settings.
 */
public final class KafkaAggTradePublisher implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaAggTradePublisher.class);

    private final Producer<String, String> producer;
    private final String topic;
    private final ObjectMapper objectMapper;
    private final AtomicLong sentCount = new AtomicLong(0);
    private final AtomicLong failedCount = new AtomicLong(0);

    public KafkaAggTradePublisher(String bootstrapServers, String topic) {
        this(createProducer(bootstrapServers), topic);
    }

    KafkaAggTradePublisher(Producer<String, String> producer, String topic) {
        this.producer = producer;
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        this.topic = topic.trim();
        this.objectMapper = new ObjectMapper();
    }

    private static Producer<String, String> createProducer(String bootstrapServers) {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("bootstrapServers must not be blank");
        }
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers.trim());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        return new KafkaProducer<>(props);
    }

    public void publish(AggTradeEvent event) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            failedCount.incrementAndGet();
            LOG.warn("Failed to serialize AggTradeEvent {}: {}", event, e.getMessage());
            return;
        }

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, event.getSymbol(), payload);
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                failedCount.incrementAndGet();
                LOG.warn(
                        "Failed to publish trade symbol={} id={} to {}: {}",
                        event.getSymbol(),
                        event.getAggTradeId(),
                        topic,
                        exception.toString());
            } else {
                sentCount.incrementAndGet();
            }
        });
    }

    public long getSentCount() {
        return sentCount.get();
    }

    public long getFailedCount() {
        return failedCount.get();
    }

    @Override
    public void close() {
        try {
            producer.flush();
        } finally {
            producer.close(Duration.ofSeconds(5));
        }
    }
}
