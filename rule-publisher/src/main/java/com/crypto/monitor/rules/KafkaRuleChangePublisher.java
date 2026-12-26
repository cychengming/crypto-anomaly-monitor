package com.crypto.monitor.rules;

import com.crypto.monitor.common.model.RuleDefinition;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Objects;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Publishes {@link RuleDefinition} snapshots keyed by {@code ruleKey} to the compacted Kafka topic.
 */
public final class KafkaRuleChangePublisher implements RuleChangePublisher {

    private final String topic;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final KafkaProducer<String, String> producer;

    public KafkaRuleChangePublisher(String bootstrapServers, String topic) {
        this.topic = Objects.requireNonNull(topic, "topic");
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Objects.requireNonNull(bootstrapServers, "bootstrapServers"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public void publish(RuleDefinition rule) throws Exception {
        String payload = objectMapper.writeValueAsString(rule);
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, rule.getRuleKey(), payload);
        producer.send(record).get();
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }
}
