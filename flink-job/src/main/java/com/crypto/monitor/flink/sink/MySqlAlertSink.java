package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.ThresholdAlert;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Idempotent MySQL {@link Sink} writing {@link ThresholdAlert} records with {@code ON DUPLICATE KEY UPDATE}.
 */
public class MySqlAlertSink implements Sink<ThresholdAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MySqlAlertSink.class);

    static final String UPSERT_SQL = """
            INSERT INTO alerts (
                symbol, rule_name, rule_version, severity, event_time, window_start, window_end,
                observed_value, threshold_or_baseline, contains_backfilled, is_late_updated
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                severity = VALUES(severity),
                observed_value = VALUES(observed_value),
                threshold_or_baseline = VALUES(threshold_or_baseline),
                contains_backfilled = VALUES(contains_backfilled),
                is_late_updated = GREATEST(is_late_updated, VALUES(is_late_updated)),
                updated_at = CURRENT_TIMESTAMP(3)
            """;

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final int batchSize;
    private final long flushIntervalMs;

    public MySqlAlertSink(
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
    public SinkWriter<ThresholdAlert> createWriter(WriterInitContext context) {
        return new MySqlWriter(jdbcUrl, username, password, batchSize, flushIntervalMs);
    }

    static final class MySqlWriter implements SinkWriter<ThresholdAlert> {

        private static final int MAX_ATTEMPTS = 4;
        private static final long INITIAL_BACKOFF_MS = 200L;

        private final String jdbcUrl;
        private final String username;
        private final String password;
        private final int batchSize;
        private final long flushIntervalMs;
        private final List<ThresholdAlert> buffer;
        private Connection connection;
        private long lastFlushMs;

        MySqlWriter(String jdbcUrl, String username, String password, int batchSize, long flushIntervalMs) {
            this.jdbcUrl = jdbcUrl;
            this.username = username;
            this.password = password;
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
            this.buffer = new ArrayList<>(batchSize);
            this.lastFlushMs = System.currentTimeMillis();
        }

        @Override
        public void write(ThresholdAlert alert, Context context) throws IOException, InterruptedException {
            if (alert == null) {
                return;
            }
            buffer.add(alert);
            long now = System.currentTimeMillis();
            if (buffer.size() >= batchSize || (now - lastFlushMs) >= flushIntervalMs) {
                flushBuffer();
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException, InterruptedException {
            flushBuffer();
        }

        @Override
        public void close() throws Exception {
            try {
                flushBuffer();
            } finally {
                closeConnection();
            }
        }

        private void flushBuffer() throws IOException, InterruptedException {
            if (buffer.isEmpty()) {
                lastFlushMs = System.currentTimeMillis();
                return;
            }

            long backoffMs = INITIAL_BACKOFF_MS;
            SQLException lastError = null;

            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                try {
                    Connection conn = ensureConnection();
                    try (PreparedStatement stmt = conn.prepareStatement(UPSERT_SQL)) {
                        for (ThresholdAlert alert : buffer) {
                            stmt.setString(1, alert.getSymbol());
                            stmt.setString(2, alert.getRuleName());
                            stmt.setInt(3, alert.getRuleVersion());
                            stmt.setString(4, alert.getSeverity());
                            stmt.setLong(5, alert.getEventTime());
                            stmt.setLong(6, alert.getWindowStart());
                            stmt.setLong(7, alert.getWindowEnd());
                            stmt.setBigDecimal(8, alert.getObservedValue());
                            stmt.setBigDecimal(9, alert.getThreshold());
                            stmt.setBoolean(10, alert.isContainsBackfilled());
                            stmt.setBoolean(11, alert.isLateUpdated());
                            stmt.addBatch();
                        }
                        stmt.executeBatch();
                    }
                    buffer.clear();
                    lastFlushMs = System.currentTimeMillis();
                    return;
                } catch (SQLException e) {
                    lastError = e;
                    closeConnection();
                    if (attempt < MAX_ATTEMPTS) {
                        LOG.warn(
                                "MySQL alert upsert attempt {}/{} failed ({}); retrying in {} ms",
                                attempt,
                                MAX_ATTEMPTS,
                                e.getMessage(),
                                backoffMs);
                        Thread.sleep(backoffMs);
                        backoffMs *= 2;
                    }
                }
            }

            throw new IOException("MySQL alert upsert failed after " + MAX_ATTEMPTS + " attempts", lastError);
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
                    // Best-effort close before reconnect/shutdown
                } finally {
                    connection = null;
                }
            }
        }
    }
}
