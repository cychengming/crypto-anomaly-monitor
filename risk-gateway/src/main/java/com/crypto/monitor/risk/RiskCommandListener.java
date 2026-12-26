package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Listens on Kafka {@code risk-commands} and executes immediate {@code CANCEL_ALL} kill-switch
 * cancellations inside {@link PreTradeRiskEngine}.
 */
public final class RiskCommandListener implements Runnable, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RiskCommandListener.class);

    private final String bootstrapServers;
    private final String commandsTopic;
    private final PreTradeRiskEngine engine;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final ObjectMapper objectMapper = new ObjectMapper();

    public RiskCommandListener(
            String bootstrapServers,
            String commandsTopic,
            PreTradeRiskEngine engine) {
        this.bootstrapServers = bootstrapServers;
        this.commandsTopic = commandsTopic;
        this.engine = engine;
    }

    @Override
    public void run() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "risk-gateway-cmd-" + UUID.randomUUID().toString().substring(0, 8));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(commandsTopic));
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    handleRecord(record.value());
                }
            }
        } catch (Exception e) {
            if (running.get()) {
                LOG.warn("RiskCommandListener exited unexpectedly: {}", e.getMessage());
            }
        }
    }

    void handleRecord(String json) {
        if (json == null || json.isBlank()) {
            return;
        }
        try {
            RiskCommandEvent cmd = objectMapper.readValue(json, RiskCommandEvent.class);
            if (RiskCommandEvent.CMD_CANCEL_ALL.equals(cmd.getCommandType()) && cmd.getAccountId() != null) {
                int canceled = engine.cancelAllPendingOrders(
                        cmd.getAccountId(),
                        cmd.getReason() != null ? cmd.getReason() : "HALTED kill switch",
                        cmd.getActor() != null ? cmd.getActor() : "flink-portfolio-risk");
                LOG.warn(
                        "Executed CANCEL_ALL for account={} reason='{}' canceledPending={}",
                        cmd.getAccountId(),
                        cmd.getReason(),
                        canceled);
            }
        } catch (Exception e) {
            LOG.warn("Failed to process risk command payload: {}", e.getMessage());
        }
    }

    @Override
    public void close() {
        running.set(false);
    }
}
