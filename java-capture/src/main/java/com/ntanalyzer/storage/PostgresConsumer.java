package com.ntanalyzer.storage;

import com.ntanalyzer.db.DbConfig;
import com.ntanalyzer.model.PacketRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Consumes PacketRecord objects from the BlockingQueue and writes them to PostgreSQL
 * in batches using JDBC transactions and batched PreparedStatements for maximum throughput.
 */
public class PostgresConsumer implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(PostgresConsumer.class);

    private static final String INSERT_SQL = """
        INSERT INTO packets (ts, src_ip, dst_ip, protocol, src_port, dst_port, packet_size)
        VALUES (?, ?::inet, ?::inet, ?, ?, ?, ?)
        """;

    private final BlockingQueue<PacketRecord> queue;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final int batchSize;
    private final long flushIntervalMs;

    private Connection connection;
    private PreparedStatement insertStatement;

    public PostgresConsumer(BlockingQueue<PacketRecord> queue) {
        this.queue = queue;
        this.batchSize = DbConfig.getBatchSize();
        this.flushIntervalMs = DbConfig.getFlushIntervalMs();
    }

    @Override
    public void run() {
        logger.info("PostgresConsumer thread started (Batch size: {}, Flush interval: {}ms)...",
                batchSize, flushIntervalMs);

        List<PacketRecord> batch = new ArrayList<>(batchSize);
        long lastFlushTime = System.currentTimeMillis();

        while (running.get() || !queue.isEmpty()) {
            try {
                PacketRecord record = queue.poll(100, TimeUnit.MILLISECONDS);
                if (record != null) {
                    batch.add(record);
                }

                long timeSinceLastFlush = System.currentTimeMillis() - lastFlushTime;
                boolean shouldFlush = !batch.isEmpty() && 
                        (batch.size() >= batchSize || timeSinceLastFlush >= flushIntervalMs || (!running.get() && !batch.isEmpty()));

                if (shouldFlush) {
                    flushBatch(batch);
                    batch.clear();
                    lastFlushTime = System.currentTimeMillis();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("Error during consumption/batch insert: {}", e.getMessage(), e);
            }
        }

        // Final cleanup flush
        if (!batch.isEmpty()) {
            flushBatch(batch);
            batch.clear();
        }

        closeConnection();
        logger.info("PostgresConsumer stopped cleanly.");
    }

    private void flushBatch(List<PacketRecord> records) {
        ensureConnection();
        if (insertStatement == null) {
            logger.warn("Cannot flush batch of {} records: Database connection unavailable.", records.size());
            return;
        }

        try {
            for (PacketRecord record : records) {
                insertStatement.setTimestamp(1, Timestamp.from(record.getTs()));
                insertStatement.setString(2, record.getSrcIp());
                insertStatement.setString(3, record.getDstIp());
                insertStatement.setString(4, record.getProtocol());
                
                if (record.getSrcPort() != null) {
                    insertStatement.setInt(5, record.getSrcPort());
                } else {
                    insertStatement.setNull(5, Types.INTEGER);
                }

                if (record.getDstPort() != null) {
                    insertStatement.setInt(6, record.getDstPort());
                } else {
                    insertStatement.setNull(6, Types.INTEGER);
                }

                insertStatement.setInt(7, record.getPacketSize());
                insertStatement.addBatch();
            }

            insertStatement.executeBatch();
            connection.commit();

            logger.info("Persisted batch of {} packet records to PostgreSQL. (Queue size: {})", 
                    records.size(), queue.size());

        } catch (SQLException e) {
            logger.error("Failed to execute batch insert: {}. Rolling back transaction.", e.getMessage());
            rollback();
            closeConnection(); // force reconnect on next iteration
        }
    }

    private void ensureConnection() {
        try {
            if (connection == null || connection.isClosed() || !connection.isValid(2)) {
                closeConnection();
                logger.info("Connecting to PostgreSQL at {}...", DbConfig.getJdbcUrl());
                connection = DriverManager.getConnection(
                        DbConfig.getJdbcUrl(),
                        DbConfig.getDbUser(),
                        DbConfig.getDbPassword()
                );
                connection.setAutoCommit(false); // Enable manual transaction control for batching
                insertStatement = connection.prepareStatement(INSERT_SQL);
                logger.info("Connected to PostgreSQL successfully.");
            }
        } catch (SQLException e) {
            logger.error("Could not connect to PostgreSQL: {}. Will retry...", e.getMessage());
            closeConnection();
        }
    }

    private void rollback() {
        if (connection != null) {
            try {
                connection.rollback();
            } catch (SQLException ignored) {}
        }
    }

    public void stop() {
        running.set(false);
    }

    private void closeConnection() {
        if (insertStatement != null) {
            try {
                insertStatement.close();
            } catch (SQLException ignored) {}
            insertStatement = null;
        }
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {}
            connection = null;
        }
    }
}
