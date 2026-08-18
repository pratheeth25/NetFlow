package com.ntanalyzer.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.ntanalyzer.db.DbConfig;
import com.ntanalyzer.model.PacketRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class KafkaPacketPublisher {

    private static final Logger logger = LoggerFactory.getLogger(KafkaPacketPublisher.class);

    private final String topic;
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;

    public KafkaPacketPublisher() {
        this.topic = DbConfig.getKafkaTopic();
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, DbConfig.getKafkaBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "network-packet-producer");

        this.producer = new KafkaProducer<>(props);
    }

    public void publish(PacketRecord record) {
        if (record == null) {
            return;
        }

        try {
            String json = objectMapper.writeValueAsString(record);
            ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topic, record.getSourceIp(), json);
            producer.send(producerRecord, (metadata, exception) -> {
                if (exception != null) {
                    logger.warn("Failed to publish packet to Kafka topic '{}': {}", topic, exception.getMessage());
                }
            });
        } catch (Exception e) {
            logger.error("Error serializing/publishing packet record to Kafka: {}", e.getMessage(), e);
        }
    }

    public void flush() {
        if (producer != null) {
            producer.flush();
        }
    }

    public void close() {
        if (producer != null) {
            try {
                producer.flush();
                producer.close();
            } catch (Exception ignored) {}
        }
    }
}
