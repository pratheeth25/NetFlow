package com.ntanalyzer;

import com.ntanalyzer.capture.PacketProducer;
import com.ntanalyzer.capture.PcapFileProducer;
import com.ntanalyzer.capture.SyntheticPacketProducer;
import com.ntanalyzer.db.DbConfig;
import com.ntanalyzer.db.SchemaInitializer;
import com.ntanalyzer.etl.KafkaEtlConsumer;
import com.ntanalyzer.kafka.KafkaPacketPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;

public class Main {

    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        initializeDatabaseWithRetry();

        KafkaEtlConsumer etlConsumer = new KafkaEtlConsumer();
        Thread etlThread = new Thread(etlConsumer, "kafka-etl-consumer-thread");
        etlThread.start();

        KafkaPacketPublisher publisher = new KafkaPacketPublisher();

        String inputMode = DbConfig.getInputMode();
        Runnable producerRunnable;
        SyntheticPacketProducer syntheticProducer = null;
        PacketProducer liveProducer = null;
        PcapFileProducer pcapFileProducer = null;

        switch (inputMode) {
            case "live" -> {
                liveProducer = new PacketProducer(publisher);
                producerRunnable = liveProducer;
            }
            case "pcap_file" -> {
                pcapFileProducer = new PcapFileProducer(publisher);
                producerRunnable = pcapFileProducer;
            }
            default -> {
                syntheticProducer = new SyntheticPacketProducer(publisher);
                producerRunnable = syntheticProducer;
            }
        }

        Thread producerThread = new Thread(producerRunnable, "packet-producer-thread");
        producerThread.start();

        final SyntheticPacketProducer finalSynthetic = syntheticProducer;
        final PacketProducer finalLive = liveProducer;
        final PcapFileProducer finalPcapFile = pcapFileProducer;

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (finalSynthetic != null) finalSynthetic.stop();
            if (finalLive != null) finalLive.stop();
            if (finalPcapFile != null) finalPcapFile.stop();

            publisher.flush();
            publisher.close();

            etlConsumer.stop();

            try {
                producerThread.join(3000);
                etlThread.join(5000);
            } catch (InterruptedException ignored) {}
        }, "shutdown-hook"));
    }

    private static void initializeDatabaseWithRetry() {
        int maxRetries = 5;
        int attempt = 0;
        while (attempt < maxRetries) {
            try {
                attempt++;
                SchemaInitializer.initialize();
                return;
            } catch (SQLException e) {
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }
}
