package com.ntanalyzer.capture;

import com.ntanalyzer.kafka.KafkaPacketPublisher;
import com.ntanalyzer.model.PacketRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

public class SyntheticPacketProducer implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(SyntheticPacketProducer.class);

    private final KafkaPacketPublisher kafkaPublisher;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Random random = new Random();

    private static final List<String> LOCAL_IPS = List.of(
            "192.168.1.105",
            "192.168.1.112",
            "192.168.1.140",
            "10.0.0.15",
            "10.0.0.42"
    );

    private static final List<String> REMOTE_IPS = List.of(
            "142.250.190.46",
            "1.1.1.1",
            "8.8.8.8",
            "13.225.103.28",
            "151.101.65.140",
            "104.244.42.1",
            "185.199.108.153"
    );

    private record TrafficPattern(String protocol, Integer defaultDstPort, int minSize, int maxSize) {}

    private static final List<TrafficPattern> PATTERNS = List.of(
            new TrafficPattern("TCP", 443, 200, 1480),
            new TrafficPattern("TCP", 80, 120, 1200),
            new TrafficPattern("UDP", 53, 64, 256),
            new TrafficPattern("TCP", 22, 80, 450),
            new TrafficPattern("UDP", 443, 300, 1350),
            new TrafficPattern("ICMP", null, 64, 84),
            new TrafficPattern("TCP", 8080, 100, 900)
    );

    public SyntheticPacketProducer(KafkaPacketPublisher kafkaPublisher) {
        this.kafkaPublisher = kafkaPublisher;
    }

    @Override
    public void run() {
        while (running.get()) {
            try {
                int burst = random.nextInt(5) + 1;
                for (int i = 0; i < burst && running.get(); i++) {
                    PacketRecord record = createRandomPacket();
                    kafkaPublisher.publish(record);
                }
                Thread.sleep(50 + random.nextInt(200));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.warn("Synthetic generator error: {}", e.getMessage());
            }
        }
    }

    private PacketRecord createRandomPacket() {
        boolean isOutbound = random.nextBoolean();
        String localIp = LOCAL_IPS.get(random.nextInt(LOCAL_IPS.size()));
        String remoteIp = REMOTE_IPS.get(random.nextInt(REMOTE_IPS.size()));
        TrafficPattern pattern = PATTERNS.get(random.nextInt(PATTERNS.size()));

        String srcIp = isOutbound ? localIp : remoteIp;
        String dstIp = isOutbound ? remoteIp : localIp;

        Integer srcPort = null;
        Integer dstPort = null;

        if (pattern.defaultDstPort != null) {
            int ephemeralPort = 49152 + random.nextInt(16383);
            srcPort = isOutbound ? ephemeralPort : pattern.defaultDstPort;
            dstPort = isOutbound ? pattern.defaultDstPort : ephemeralPort;
        }

        int size = pattern.minSize + random.nextInt(Math.max(1, pattern.maxSize - pattern.minSize));

        return new PacketRecord(
                Instant.now(),
                srcIp,
                dstIp,
                pattern.protocol,
                srcPort,
                dstPort,
                size
        );
    }

    public void stop() {
        running.set(false);
    }
}
