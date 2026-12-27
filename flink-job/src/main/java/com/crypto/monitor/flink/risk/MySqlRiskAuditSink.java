package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.RiskAuditEvent;
import com.crypto.monitor.flink.sink.InfluxLineBatchWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Idempotent batched MySQL {@link Sink} consuming {@link RiskAuditEvent} records from Kafka
 * {@code risk-audit} and inserting into {@code risk_audit_log} with {@code INSERT IGNORE} keyed
 * on unique {@code audit_id} for {@code AT_LEAST_ONCE} replay deduplication.
 */
public class MySqlRiskAuditSink implements Sink<RiskAuditEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MySqlRiskAuditSink.class);

    static final String INSERT_AUDIT_SQL = """
            INSERT IGNORE INTO risk_audit_log (
                audit_id, audit_type, account_id, order_id, symbol, side, quantity, mark_price,
                decision, reason, actor, event_time
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final int batchSize;
    private final long flushIntervalMs;

    public MySqlRiskAuditSink(
            String jdbcUrl,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs) {
        this.jdbcUrl = InfluxLineBatchWriter.requireNonBlank(jdbcUrl, "jdbcUrl");
        this.username = InfluxLineBatchWriter.requireNonBlank(username, "username");
        this.password = password != null ? password : "";
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (flushIntervalMs < 0) {
            throw new IllegalArgumentException("flushIntervalMs must be non-negative");
        }
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
    }

    @Override
    public SinkWriter<RiskAuditEvent> createWriter(WriterInitContext context) {
        return new Writer(jdbcUrl, username, password, batchSize, flushIntervalMs);
    }

    static final class Writer implements SinkWriter<RiskAuditEvent> {

        private static final int MAX_ATTEMPTS = 4;
        private static final long INITIAL_BACKOFF_MS = 200L;

        private final String jdbcUrl;
        private final String username;
        private final String password;
        private final int batchSize;
        private final long flushIntervalMs;
        private final List<RiskAuditEvent> buffer;
        private Connection connection;
        private long lastFlushMs;

        Writer(String jdbcUrl, String username, String password, int batchSize, long flushIntervalMs) {
            this.jdbcUrl = jdbcUrl;
            this.username = username;
            this.password = password;
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
            this.buffer = new ArrayList<>(batchSize);
            this.lastFlushMs = System.currentTimeMillis();
        }

        @Override
        public void write(RiskAuditEvent event, Context context) throws IOException, InterruptedException {
            if (event == null || event.getAccountId() == null) {
                return;
            }
            buffer.add(event);
            long now = System.currentTimeMillis();
            if (buffer.size() >= batchSize || (now - lastFlushMs) >= flushIntervalMs) {
                flushBatch();
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException, InterruptedException {
            flushBatch();
        }

        @Override
        public void close() throws Exception {
            try {
                flushBatch();
            } finally {
                closeConnection();
            }
        }

        private void flushBatch() throws IOException, InterruptedException {
            if (buffer.isEmpty()) {
                return;
            }

            long backoffMs = INITIAL_BACKOFF_MS;
            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                try {
                    Connection conn = ensureConnection();
                    boolean previousAutoCommit = conn.getAutoCommit();
                    conn.setAutoCommit(false);
                    try (PreparedStatement stmt = conn.prepareStatement(INSERT_AUDIT_SQL)) {
                        for (RiskAuditEvent event : buffer) {
                            stmt.setString(1, event.getAuditId());
                            stmt.setString(2, event.getAuditType());
                            stmt.setString(3, event.getAccountId());
                            setNullableString(stmt, 4, event.getOrderId());
                            setNullableString(stmt, 5, event.getSymbol());
                            setNullableString(stmt, 6, event.getSide());
                            setNullableDecimal(stmt, 7, event.getQuantity());
                            setNullableDecimal(stmt, 8, event.getMarkPrice());
                            stmt.setString(9, event.getDecision());
                            stmt.setString(10, truncate(event.getReason(), 255));
                            stmt.setString(11, event.getActor() != null ? event.getActor() : "gateway");
                            stmt.setLong(12, event.getEventTime());
                            stmt.addBatch();
                        }
                        stmt.executeBatch();
                        conn.commit();
                        buffer.clear();
                        lastFlushMs = System.currentTimeMillis();
                        return;
                    } catch (SQLException sqlEx) {
                        try {
                            conn.rollback();
                        } catch (SQLException ignored) {
                        }
                        throw sqlEx;
                    } finally {
                        try {
                            conn.setAutoCommit(previousAutoCommit);
                        } catch (SQLException ignored) {
                        }
                    }
                } catch (SQLException e) {
                    closeConnection();
                    if (attempt == MAX_ATTEMPTS) {
                        throw new IOException("Failed writing risk_audit_log batch to MySQL", e);
                    }
                    LOG.warn("MySqlRiskAuditSink flush attempt {}/{} failed ({}); retrying in {} ms",
                            attempt, MAX_ATTEMPTS, e.getMessage(), backoffMs);
                    Thread.sleep(backoffMs);
                    backoffMs *= 2L;
                }
            }
        }

        private Connection ensureConnection() throws SQLException {
            if (connection == null || connection.isClosed() || !connection.isValid(2)) {
                closeConnection();
                connection = DriverManager.getConnection(jdbcUrl, username, password);
            }
            return connection;
        }

        private void closeConnection() {
            if (connection != null) {
                try {
                    connection.close();
                } catch (SQLException ignored) {
                } finally {
                    connection = null;
                }
            }
        }

        private static void setNullableString(PreparedStatement stmt, int idx, String value) throws SQLException {
            if (value == null) {
                stmt.setNull(idx, Types.VARCHAR);
            } else {
                stmt.setString(idx, value);
            }
        }

        private static void setNullableDecimal(PreparedStatement stmt, int idx, BigDecimal value) throws SQLException {
            if (value == null) {
                stmt.setNull(idx, Types.DECIMAL);
            } else {
                stmt.setBigDecimal(idx, value);
            }
        }

        private static String truncate(String s, int maxLen) {
            if (s == null) {
                return "";
            }
            return s.length() <= maxLen ? s : s.substring(0, maxLen);
        }
    }
}
