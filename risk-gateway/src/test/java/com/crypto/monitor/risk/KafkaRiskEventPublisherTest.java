package com.crypto.monitor.risk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.crypto.monitor.common.config.KafkaTopics;
import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskAuditEvent;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

class KafkaRiskEventPublisherTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void criticalEventsThrowOnFailureWhileOrderAndAuditPublishAsync() throws Exception {
        MockProducer<String, String> okProducer = new MockProducer<>(
                true, null, new StringSerializer(), new StringSerializer());

        try (KafkaRiskEventPublisher publisher = new KafkaRiskEventPublisher(
                okProducer,
                KafkaTopics.SIMULATED_ORDERS,
                KafkaTopics.SIMULATED_FILLS,
                KafkaTopics.RISK_COMMANDS,
                KafkaTopics.RISK_AUDIT,
                5_000L)) {
            SimulatedFillEvent fill = new SimulatedFillEvent(
                    "exec-1", "ord-1", "acct-steady", "BTCUSDT", "BUY",
                    new BigDecimal("0.1"), new BigDecimal("50000"), BigDecimal.ZERO, 1_735_100_000_000L);
            RiskCommandEvent cmd = new RiskCommandEvent(
                    "cmd-1", "acct-steady", RiskCommandEvent.CMD_CANCEL_ALL, RiskControlState.HALTED,
                    "Breach", "flink", 1_735_100_001_000L);
            SimulatedOrderEvent order = new SimulatedOrderEvent(
                    "ord-1", "acct-steady", "BTCUSDT", "BUY", "MARKET",
                    new BigDecimal("0.1"), null, new BigDecimal("50000"), "PENDING", null, false, 1_735_100_000_000L);

            publisher.publishFill(fill);
            publisher.publishCommand(cmd);
            publisher.publishOrder(order);

            KafkaRiskAuditStore auditStore = new KafkaRiskAuditStore(stubLoader(), publisher);
            auditStore.appendAudit(
                    "ORDER", "acct-steady", "ord-1", "BTCUSDT", "BUY",
                    new BigDecimal("0.1"), new BigDecimal("50000"),
                    "APPROVED", "OK", "gateway", 1_735_100_000_000L);

            assertThat(publisher.getCriticalPublishFailures()).isZero();
            assertThat(publisher.getAsyncPublishFailures()).isZero();
            assertThat(publisher.getAsyncPublishSuccesses()).isEqualTo(2L);
            assertThat(okProducer.history()).hasSize(4);

            ProducerRecord<String, String> auditRecord = okProducer.history().get(3);
            assertThat(auditRecord.topic()).isEqualTo(KafkaTopics.RISK_AUDIT);
            assertThat(auditRecord.key()).isEqualTo("acct-steady");
            RiskAuditEvent decoded = objectMapper.readValue(auditRecord.value(), RiskAuditEvent.class);
            assertThat(decoded.getAuditId()).startsWith("aud-");
            assertThat(decoded.getDecision()).isEqualTo("APPROVED");
        }
    }

    @Test
    void criticalEventsFailLoudlyAndAsyncRecordsFailureMetricsOnBrokerError() {
        RuntimeException brokerError = new RuntimeException("Kafka broker unavailable");
        MockProducer<String, String> failingProducer = new MockProducer<>(
                false, null, new StringSerializer(), new StringSerializer()) {
            @Override
            public synchronized Future<RecordMetadata> send(ProducerRecord<String, String> record) {
                return CompletableFuture.failedFuture(brokerError);
            }

            @Override
            public synchronized Future<RecordMetadata> send(ProducerRecord<String, String> record, Callback callback) {
                if (callback != null) {
                    callback.onCompletion(null, brokerError);
                }
                return CompletableFuture.failedFuture(brokerError);
            }
        };

        try (KafkaRiskEventPublisher publisher = new KafkaRiskEventPublisher(
                failingProducer,
                KafkaTopics.SIMULATED_ORDERS,
                KafkaTopics.SIMULATED_FILLS,
                KafkaTopics.RISK_COMMANDS,
                KafkaTopics.RISK_AUDIT,
                5_000L)) {
            SimulatedFillEvent fill = new SimulatedFillEvent(
                    "exec-fail", "ord-fail", "acct-steady", "BTCUSDT", "BUY",
                    new BigDecimal("0.1"), new BigDecimal("50000"), BigDecimal.ZERO, 1_735_100_000_000L);
            RiskCommandEvent cmd = new RiskCommandEvent(
                    "cmd-fail", "acct-steady", RiskCommandEvent.CMD_RESET_CONTROL, RiskControlState.ACTIVE,
                    "Manual", "alice", 1_735_100_001_000L);

            assertThatThrownBy(() -> publisher.publishFill(fill))
                    .isInstanceOf(RiskEventPublishException.class)
                    .hasMessageContaining(KafkaTopics.SIMULATED_FILLS);
            assertThatThrownBy(() -> publisher.publishCommand(cmd))
                    .isInstanceOf(RiskEventPublishException.class)
                    .hasMessageContaining(KafkaTopics.RISK_COMMANDS);
            assertThat(publisher.getCriticalPublishFailures()).isEqualTo(2L);

            // Non-blocking audit path does not throw on caller thread; tracks error count instead.
            KafkaRiskAuditStore auditStore = new KafkaRiskAuditStore(stubLoader(), publisher);
            auditStore.appendAudit(
                    "ORDER", "acct-steady", "ord-2", "BTCUSDT", "BUY",
                    new BigDecimal("0.1"), new BigDecimal("50000"),
                    "REJECTED", "COLLAR", "gateway", 1_735_100_002_000L);
            assertThat(publisher.getAsyncPublishFailures()).isEqualTo(1L);
        }
    }

    private static RiskAuditStore stubLoader() {
        return new RiskAuditStore() {
            @Override
            public Map<String, AccountRiskLimits> loadAccounts() {
                return Map.of("acct-steady", AccountRiskLimits.defaultFor("acct-steady"));
            }

            @Override
            public void appendAudit(
                    String auditType, String accountId, String orderId, String symbol, String side,
                    BigDecimal quantity, BigDecimal markPrice, String decision, String reason,
                    String actor, long eventTime) {
            }
        };
    }
}
