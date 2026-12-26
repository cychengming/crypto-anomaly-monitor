package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes simulated risk gateway events keyed by {@code accountId} into Kafka.
 */
public final class KafkaRiskEventPublisher implements RiskEventPublisher {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaRiskEventPublisher.class);

    private final String ordersTopic;
    private final String fillsTopic;
    private final String commandsTopic;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final KafkaProducer<String, String> producer;

    public KafkaRiskEventPublisher(
            String bootstrapServers,
            String ordersTopic,
            String fillsTopic,
            String commandsTopic) {
        this.ordersTopic = ordersTopic;
        this.fillsTopic = fillsTopic;
        this.commandsTopic = commandsTopic;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public void publishOrder(SimulatedOrderEvent order) {
        sendSync(ordersTopic, order.getAccountId(), order);
    }

    @Override
    public void publishFill(SimulatedFillEvent fill) {
        sendSync(fillsTopic, fill.getAccountId(), fill);
    }

    @Override
    public void publishCommand(RiskCommandEvent command) {
        sendSync(commandsTopic, command.getAccountId(), command);
    }

    private void sendSync(String topic, String key, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            producer.send(new ProducerRecord<>(topic, key, json)).get();
        } catch (Exception e) {
            LOG.warn("Failed publishing risk event to topic={} key={}: {}", topic, key, e.getMessage());
        }
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }
}
