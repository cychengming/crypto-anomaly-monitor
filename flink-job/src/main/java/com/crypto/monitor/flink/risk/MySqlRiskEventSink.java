package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.PortfolioRiskEvent;
import com.crypto.monitor.flink.sink.InfluxLineBatchWriter;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Idempotent MySQL {@link Sink} writing {@link PortfolioRiskEvent} transitions into {@code risk_events}.
 */
public class MySqlRiskEventSink implements Sink<PortfolioRiskEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MySqlRiskEventSink.class);

    private static final String INSERT_SQL = """
            INSERT IGNORE INTO risk_events (
                account_id, event_type, control_state, drawdown_pct, margin_utilization,
                equity, reason, event_time
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final String jdbcUrl;
    private final String username;
    private final String password;

    public MySqlRiskEventSink(String jdbcUrl, String username, String password) {
        this.jdbcUrl = InfluxLineBatchWriter.requireNonBlank(jdbcUrl, "jdbcUrl");
        this.username = InfluxLineBatchWriter.requireNonBlank(username, "username");
        this.password = password != null ? password : "";
    }

    @Override
    public SinkWriter<PortfolioRiskEvent> createWriter(WriterInitContext context) {
        return new Writer(jdbcUrl, username, password);
    }

    private static final class Writer implements SinkWriter<PortfolioRiskEvent> {

        private final String jdbcUrl;
        private final String username;
        private final String password;
        private Connection connection;

        private Writer(String jdbcUrl, String username, String password) {
            this.jdbcUrl = jdbcUrl;
            this.username = username;
            this.password = password;
        }

        @Override
        public void write(PortfolioRiskEvent event, Context context) throws IOException {
            if (event == null || event.getAccountId() == null) {
                return;
            }
            for (int attempt = 1; attempt <= 3; attempt++) {
                try {
                    Connection conn = ensureConnection();
                    try (PreparedStatement stmt = conn.prepareStatement(INSERT_SQL)) {
                        stmt.setString(1, event.getAccountId());
                        stmt.setString(2, event.getEventType());
                        stmt.setString(3, event.getControlState());
                        stmt.setBigDecimal(4, event.getDrawdownPct());
                        stmt.setBigDecimal(5, event.getMarginUtilization());
                        stmt.setBigDecimal(6, event.getEquity());
                        stmt.setString(7, event.getReason());
                        stmt.setLong(8, event.getEventTime());
                        stmt.executeUpdate();
                    }
                    return;
                } catch (SQLException e) {
                    closeConnection();
                    if (attempt == 3) {
                        throw new IOException("Failed writing risk_events row to MySQL", e);
                    }
                    LOG.warn("MySqlRiskEventSink attempt {}/3 failed ({}); retrying", attempt, e.getMessage());
                }
            }
        }

        @Override
        public void flush(boolean endOfInput) {
        }

        @Override
        public void close() {
            closeConnection();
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
                    // Best-effort close
                } finally {
                    connection = null;
                }
            }
        }
    }
}
