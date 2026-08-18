package com.ntanalyzer.etl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.ntanalyzer.db.DbConfig;
import com.ntanalyzer.model.PacketRecord;
import com.ntanalyzer.model.TransformedPacket;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class KafkaEtlConsumer implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(KafkaEtlConsumer.class);

    private static final String INSERT_SQL = """
        INSERT INTO packets (
            timestamp, source_ip, destination_ip, protocol,
            source_port, destination_port, packet_size,
            communication_pair, time_bucket, packet_size_category
        )
        VALUES (?, ?::inet, ?::inet, ?, ?, ?, ?, ?, ?, ?)
        """;

    private final String topic;
    private final int batchSize;
    private final long flushIntervalMs;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final ObjectMapper objectMapper;

    private KafkaConsumer<String, String> consumer;
    private Connection connection;
    private PreparedStatement insertStatement;

    public KafkaEtlConsumer() {
        this.topic = DbConfig.getKafkaTopic();
        this.batchSize = DbConfig.getBatchSize();
        this.flushIntervalMs = DbConfig.getFlushIntervalMs();
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    private KafkaConsumer<String, String> createKafkaConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, DbConfig.getKafkaBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, DbConfig.getKafkaConsumerGroup());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, batchSize * 2);

        KafkaConsumer<String, String> kc = new KafkaConsumer<>(props);
        kc.subscribe(Collections.singletonList(topic));
        return kc;
    }

    @Override
    public void run() {
        try {
            this.consumer = createKafkaConsumer();
        } catch (Exception e) {
            logger.error("Failed to initialize Kafka consumer: {}", e.getMessage());
        }

        List<TransformedPacket> batch = new ArrayList<>(batchSize);
        long lastFlushTime = System.currentTimeMillis();

        while (running.get()) {
            try {
                if (consumer == null) {
                    Thread.sleep(2000);
                    try {
                        consumer = createKafkaConsumer();
                    } catch (Exception e) {
                        continue;
                    }
                }

                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));

                for (ConsumerRecord<String, String> record : records) {
                    TransformedPacket transformed = processRecord(record.value());
                    if (transformed != null) {
                        batch.add(transformed);
                    }
                }

                long elapsed = System.currentTimeMillis() - lastFlushTime;
                boolean shouldFlush = !batch.isEmpty() && 
                        (batch.size() >= batchSize || elapsed >= flushIntervalMs || !running.get());

                if (shouldFlush) {
                    flushBatch(batch);
                    batch.clear();
                    lastFlushTime = System.currentTimeMillis();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("Error in ETL loop: {}", e.getMessage(), e);
            }
        }

        if (!batch.isEmpty()) {
            flushBatch(batch);
            batch.clear();
        }

        closeResources();
    }

    private TransformedPacket processRecord(String jsonValue) {
        if (jsonValue == null || jsonValue.isBlank()) {
            return null;
        }

        try {
            PacketRecord raw = objectMapper.readValue(jsonValue, PacketRecord.class);

            if (raw.getSourceIp() == null || raw.getSourceIp().isBlank() ||
                raw.getDestinationIp() == null || raw.getDestinationIp().isBlank()) {
                return null;
            }

            if (raw.getPacketSize() <= 0) {
                return null;
            }

            return TransformedPacket.from(raw);

        } catch (Exception e) {
            return null;
        }
    }

    private void flushBatch(List<TransformedPacket> packets) {
        ensureDbConnection();
        if (insertStatement == null) {
            return;
        }

        try {
            for (TransformedPacket packet : packets) {
                insertStatement.setTimestamp(1, Timestamp.from(packet.getTimestamp()));
                insertStatement.setString(2, packet.getSourceIp());
                insertStatement.setString(3, packet.getDestinationIp());
                insertStatement.setString(4, packet.getProtocol());

                if (packet.getSourcePort() != null) {
                    insertStatement.setInt(5, packet.getSourcePort());
                } else {
                    insertStatement.setNull(5, Types.INTEGER);
                }

                if (packet.getDestinationPort() != null) {
                    insertStatement.setInt(6, packet.getDestinationPort());
                } else {
                    insertStatement.setNull(6, Types.INTEGER);
                }

                insertStatement.setInt(7, packet.getPacketSize());
                insertStatement.setString(8, packet.getCommunicationPair());
                insertStatement.setTimestamp(9, Timestamp.from(packet.getTimeBucket()));
                insertStatement.setString(10, packet.getPacketSizeCategory());

                insertStatement.addBatch();
            }

            insertStatement.executeBatch();
            connection.commit();

        } catch (SQLException e) {
            rollback();
            closeDbConnection();
        }
    }

    private void ensureDbConnection() {
        try {
            if (connection == null || connection.isClosed() || !connection.isValid(2)) {
                closeDbConnection();
                connection = DriverManager.getConnection(
                        DbConfig.getJdbcUrl(),
                        DbConfig.getDbUser(),
                        DbConfig.getDbPassword()
                );
                connection.setAutoCommit(false);
                insertStatement = connection.prepareStatement(INSERT_SQL);
            }
        } catch (SQLException e) {
            closeDbConnection();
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

    private void closeDbConnection() {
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

    private void closeResources() {
        if (consumer != null) {
            try {
                consumer.close();
            } catch (Exception ignored) {}
        }
        closeDbConnection();
    }
}
