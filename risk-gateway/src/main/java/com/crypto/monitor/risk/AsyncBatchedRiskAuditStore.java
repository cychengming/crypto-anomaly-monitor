package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lock-free, bounded-queue asynchronous JDBC batch writer for {@code risk_audit_log}.
 * Removes synchronous MySQL I/O and global monitor contention from the pre-trade hot path.
 */
public final class AsyncBatchedRiskAuditStore implements RiskAuditStore, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(AsyncBatchedRiskAuditStore.class);
    private static final int DEFAULT_QUEUE_CAPACITY = 16_384;
    private static final int MAX_WRITE_ATTEMPTS = 3;

    private static final String INSERT_AUDIT_SQL = """
            INSERT INTO risk_audit_log (
                audit_type, account_id, order_id, symbol, side, quantity, mark_price,
                decision, reason, actor, event_time
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private record AuditEntry(
            String auditType,
            String accountId,
            String orderId,
            String symbol,
            String side,
            BigDecimal quantity,
            BigDecimal markPrice,
            String decision,
            String reason,
            String actor,
            long eventTime) {
    }

    private final RiskAuditStore accountLoader;
    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final int batchSize;
    private final long flushIntervalMs;
    private final BlockingQueue<AuditEntry> queue;
    private final Semaphore wakeSignal = new Semaphore(0);
    private final AtomicBoolean wakePending = new AtomicBoolean(false);
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong droppedCount = new AtomicLong();
    private final AtomicLong persistedCount = new AtomicLong();
    private final AtomicLong lastDropWarnMs = new AtomicLong();
    private final Object flushLock = new Object();
    private final Thread writerThread;
    private Connection connection;

    public AsyncBatchedRiskAuditStore(
            String jdbcUrl,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs) {
        this(
                new MySqlRiskAuditStore(jdbcUrl, username, password),
                jdbcUrl,
                username,
                password,
                batchSize,
                flushIntervalMs,
                DEFAULT_QUEUE_CAPACITY);
    }

    public AsyncBatchedRiskAuditStore(
            RiskAuditStore accountLoader,
            String jdbcUrl,
            String username,
            String password,
            int batchSize,
            long flushIntervalMs,
            int queueCapacity) {
        this.accountLoader = Objects.requireNonNull(accountLoader, "accountLoader");
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        this.username = Objects.requireNonNull(username, "username");
        this.password = password != null ? password : "";
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (flushIntervalMs <= 0) {
            throw new IllegalArgumentException("flushIntervalMs must be positive");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive");
        }
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.writerThread = new Thread(this::runWriterLoop, "risk-audit-batch-writer");
        this.writerThread.setDaemon(true);
        this.writerThread.start();
    }

    @Override
    public Map<String, AccountRiskLimits> loadAccounts() throws Exception {
        return accountLoader.loadAccounts();
    }

    @Override
    public void appendAudit(
            String auditType,
            String accountId,
            String orderId,
            String symbol,
            String side,
            BigDecimal quantity,
            BigDecimal markPrice,
            String decision,
            String reason,
            String actor,
            long eventTime) {
        AuditEntry entry = new AuditEntry(
                auditType, accountId, orderId, symbol, side, quantity, markPrice,
                decision, reason, actor, eventTime);
        if (!queue.offer(entry)) {
            long dropped = droppedCount.incrementAndGet();
            long now = System.currentTimeMillis();
            long prevWarn = lastDropWarnMs.get();
            if ((now - prevWarn) >= 5_000L && lastDropWarnMs.compareAndSet(prevWarn, now)) {
                LOG.warn("risk_audit_log async queue full; total dropped audit entries={}", dropped);
            }
            return;
        }
        if (queue.size() >= batchSize && wakePending.compareAndSet(false, true)) {
            wakeSignal.release();
        }
    }

    public void flushNow() {
        synchronized (flushLock) {
            drainAndWriteAll();
        }
    }

    public long getDroppedCount() {
        return droppedCount.get();
    }

    public long getPersistedCount() {
        return persistedCount.get();
    }

    public int getQueuedCount() {
        return queue.size();
    }

    @Override
    public void close() {
        running.set(false);
        wakeSignal.release();
        writerThread.interrupt();
        try {
            writerThread.join(3_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        flushNow();
        synchronized (flushLock) {
            closeConnectionQuietly();
        }
    }

    private void runWriterLoop() {
        while (running.get() || !queue.isEmpty()) {
            try {
                wakeSignal.tryAcquire(flushIntervalMs, TimeUnit.MILLISECONDS);
                wakePending.set(false);
                if (!queue.isEmpty()) {
                    synchronized (flushLock) {
                        drainAndWriteAll();
                    }
                }
            } catch (InterruptedException e) {
                if (!running.get()) {
                    break;
                }
            } catch (Exception e) {
                LOG.warn("Unexpected error in async risk audit writer loop: {}", e.getMessage());
            }
        }
    }

    private void drainAndWriteAll() {
        List<AuditEntry> batch = new ArrayList<>(batchSize);
        while (!queue.isEmpty()) {
            batch.clear();
            queue.drainTo(batch, batchSize);
            if (!batch.isEmpty()) {
                writeBatchWithRetry(batch);
            }
        }
    }

    private void writeBatchWithRetry(List<AuditEntry> batch) {
        long backoffMs = 150L;
        for (int attempt = 1; attempt <= MAX_WRITE_ATTEMPTS; attempt++) {
            try {
                Connection conn = ensureConnection();
                boolean previousAutoCommit = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try (PreparedStatement stmt = conn.prepareStatement(INSERT_AUDIT_SQL)) {
                    for (AuditEntry e : batch) {
                        stmt.setString(1, e.auditType());
                        stmt.setString(2, e.accountId());
                        setNullableString(stmt, 3, e.orderId());
                        setNullableString(stmt, 4, e.symbol());
                        setNullableString(stmt, 5, e.side());
                        setNullableDecimal(stmt, 6, e.quantity());
                        setNullableDecimal(stmt, 7, e.markPrice());
                        stmt.setString(8, e.decision());
                        stmt.setString(9, truncate(e.reason(), 255));
                        stmt.setString(10, e.actor() != null ? e.actor() : "system");
                        stmt.setLong(11, e.eventTime());
                        stmt.addBatch();
                    }
                    stmt.executeBatch();
                    conn.commit();
                    persistedCount.addAndGet(batch.size());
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
                closeConnectionQuietly();
                if (attempt == MAX_WRITE_ATTEMPTS) {
                    droppedCount.addAndGet(batch.size());
                    LOG.warn("Failed writing batch of {} audit rows after {} attempts: {}",
                            batch.size(), MAX_WRITE_ATTEMPTS, e.getMessage());
                    return;
                }
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
                backoffMs *= 2L;
            }
        }
    }

    private Connection ensureConnection() throws SQLException {
        if (connection == null || connection.isClosed() || !connection.isValid(2)) {
            closeConnectionQuietly();
            connection = DriverManager.getConnection(jdbcUrl, username, password);
        }
        return connection;
    }

    private void closeConnectionQuietly() {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
            }
            connection = null;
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
