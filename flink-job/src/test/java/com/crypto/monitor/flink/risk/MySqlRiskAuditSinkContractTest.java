package com.crypto.monitor.flink.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.risk.RiskAuditEvent;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

@Testcontainers(disabledWithoutDocker = true)
class MySqlRiskAuditSinkContractTest {

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>(DockerImageName.parse("mysql:8.4.13"))
            .withDatabaseName("crypto_monitor")
            .withUsername("monitor")
            .withPassword("monitorpassword123")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("../infra/mysql/init/01-schema.sql"),
                    "/docker-entrypoint-initdb.d/01-schema.sql");

    @Test
    void persistsBatchAndDeduplicatesReplayedAuditIds() throws Exception {
        MySqlRiskAuditSink sink = new MySqlRiskAuditSink(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword(), 10, 50L);

        long now = System.currentTimeMillis();
        try (SinkWriter<RiskAuditEvent> writer = sink.createWriter(null)) {
            RiskAuditEvent approved = new RiskAuditEvent(
                    "aud-contract-1", "ORDER", "acct-steady", "ord-100", "BTCUSDT", "BUY",
                    new BigDecimal("0.25000000"), new BigDecimal("50000.00000000"),
                    "APPROVED", "OK", "gateway", now);
            RiskAuditEvent duplicateReplay = new RiskAuditEvent(
                    "aud-contract-1", "ORDER", "acct-steady", "ord-100", "BTCUSDT", "BUY",
                    new BigDecimal("0.25000000"), new BigDecimal("50000.00000000"),
                    "APPROVED", "OK", "gateway", now);
            RiskAuditEvent reset = new RiskAuditEvent(
                    "aud-contract-2", "CONTROL_RESET", "acct-noisy", null, null, null,
                    null, null, "ACTIVE", "Operator verified", "alice", now + 1000L);

            writer.write(approved, null);
            writer.write(duplicateReplay, null);
            writer.write(reset, null);
            writer.flush(true);
        }

        try (Connection conn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT COUNT(*) AS cnt FROM risk_audit_log WHERE audit_id IN ('aud-contract-1', 'aud-contract-2')")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt("cnt")).isEqualTo(2);
        }
    }
}
