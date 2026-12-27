package com.crypto.monitor.risk;

import com.crypto.monitor.common.config.KafkaTopics;
import com.crypto.monitor.common.risk.RiskAuditEvent;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes simulated risk gateway events keyed by {@code accountId} into Kafka with
 * criticality-split delivery semantics:
 * <ul>
 *   <li>Critical ledger/kill-switch events ({@code simulated-fills}, {@code risk-commands}) wait
 *       for synchronous broker {@code acks=all} and fail loudly via {@link RiskEventPublishException}.</li>
 *   <li>High-volume order lifecycle &amp; audit events ({@code simulated-orders}, {@code risk-audit})
 *       publish asynchronously with {@code linger.ms=5}, {@code acks=all}, and error metrics.</li>
 * </ul>
 */
public final class KafkaRiskEventPublisher implements RiskEventPublisher {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaRiskEventPublisher.class);
    private static final long DEFAULT_SYNC_TIMEOUT_MS = 10_000L;

    private final String ordersTopic;
    private final String fillsTopic;
    private final String commandsTopic;
    private final String auditTopic;
    private final long syncTimeoutMs;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Producer<String, String> producer;
    private final AtomicLong criticalPublishFailures = new AtomicLong();
    private final AtomicLong asyncPublishSuccesses = new AtomicLong();
    private final AtomicLong asyncPublishFailures = new AtomicLong();

    public KafkaRiskEventPublisher(
            String bootstrapServers,
            String ordersTopic,
            String fillsTopic,
            String commandsTopic) {
        this(bootstrapServers, ordersTopic, fillsTopic, commandsTopic, KafkaTopics.RISK_AUDIT);
    }

    public KafkaRiskEventPublisher(
            String bootstrapServers,
            String ordersTopic,
            String fillsTopic,
            String commandsTopic,
            String auditTopic) {
        this(
                createProducer(bootstrapServers),
                ordersTopic,
                fillsTopic,
                commandsTopic,
                auditTopic,
                DEFAULT_SYNC_TIMEOUT_MS);
    }

    KafkaRiskEventPublisher(
            Producer<String, String> producer,
            String ordersTopic,
            String fillsTopic,
            String commandsTopic,
            String auditTopic,
            long syncTimeoutMs) {
        this.producer = Objects.requireNonNull(producer, "producer");
        this.ordersTopic = ordersTopic;
        this.fillsTopic = fillsTopic;
        this.commandsTopic = commandsTopic;
        this.auditTopic = auditTopic;
        this.syncTimeoutMs = syncTimeoutMs;
    }

    private static Producer<String, String> createProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        return new KafkaProducer<>(props);
    }

    @Override
    public void publishOrder(SimulatedOrderEvent order) {
        sendAsyncBatched(ordersTopic, order.getAccountId(), order);
    }

    @Override
    public void publishFill(SimulatedFillEvent fill) {
        sendSyncCritical(fillsTopic, fill.getAccountId(), fill);
    }

    @Override
    public void publishCommand(RiskCommandEvent command) {
        sendSyncCritical(commandsTopic, command.getAccountId(), command);
    }

    @Override
    public void publishAudit(RiskAuditEvent audit) {
        sendAsyncBatched(auditTopic, audit.getAccountId(), audit);
    }

    public void flush() {
        producer.flush();
    }

    public long getCriticalPublishFailures() {
        return criticalPublishFailures.get();
    }

    public long getAsyncPublishSuccesses() {
        return asyncPublishSuccesses.get();
    }

    public long getAsyncPublishFailures() {
        return asyncPublishFailures.get();
    }

    private void sendSyncCritical(String topic, String key, Object payload) {
        String json = serialize(topic, key, payload);
        try {
            producer.send(new ProducerRecord<>(topic, key, json))
                    .get(syncTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            criticalPublishFailures.incrementAndGet();
            LOG.error("Interrupted while publishing critical risk event to topic={} key={}", topic, key, e);
            throw new RiskEventPublishException(topic, key,
                    "Interrupted publishing critical event to " + topic, e);
        } catch (Exception e) {
            criticalPublishFailures.incrementAndGet();
            LOG.error("Failed publishing critical risk event to topic={} key={}: {}", topic, key, e.getMessage(), e);
            throw new RiskEventPublishException(topic, key,
                    "Failed publishing critical event to " + topic + ": " + e.getMessage(), e);
        }
    }

    private void sendAsyncBatched(String topic, String key, Object payload) {
        String json = serialize(topic, key, payload);
        try {
            producer.send(new ProducerRecord<>(topic, key, json), (metadata, ex) -> {
                if (ex != null) {
                    long total = asyncPublishFailures.incrementAndGet();
                    LOG.error("Async Kafka publish failed for topic={} key={} (totalFailures={}): {}",
                            topic, key, total, ex.getMessage());
                } else {
                    asyncPublishSuccesses.incrementAndGet();
                }
            });
        } catch (Exception e) {
            long total = asyncPublishFailures.incrementAndGet();
            LOG.error("Failed enqueuing async Kafka event for topic={} key={} (totalFailures={}): {}",
                    topic, key, total, e.getMessage());
        }
    }

    private String serialize(String topic, String key, Object payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            criticalPublishFailures.incrementAndGet();
            throw new RiskEventPublishException(topic, key,
                    "Failed serializing event for topic " + topic, e);
        }
    }

    @Override
    public void close() {
        try {
            producer.flush();
        } finally {
            producer.close();
        }
    }
}
