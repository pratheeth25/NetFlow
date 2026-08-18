package com.ntanalyzer.capture;

import com.ntanalyzer.db.DbConfig;
import com.ntanalyzer.kafka.KafkaPacketPublisher;
import com.ntanalyzer.model.PacketRecord;
import org.pcap4j.core.PacketListener;
import org.pcap4j.core.PcapHandle;
import org.pcap4j.core.PcapNativeException;
import org.pcap4j.core.Pcaps;
import org.pcap4j.packet.IcmpV4CommonPacket;
import org.pcap4j.packet.IcmpV6CommonPacket;
import org.pcap4j.packet.IpPacket;
import org.pcap4j.packet.Packet;
import org.pcap4j.packet.TcpPacket;
import org.pcap4j.packet.UdpPacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

public class PcapFileProducer implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(PcapFileProducer.class);

    private final KafkaPacketPublisher kafkaPublisher;
    private final String pcapFilePath;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private PcapHandle handle;

    public PcapFileProducer(KafkaPacketPublisher kafkaPublisher) {
        this(kafkaPublisher, DbConfig.getPcapFilePath());
    }

    public PcapFileProducer(KafkaPacketPublisher kafkaPublisher, String pcapFilePath) {
        this.kafkaPublisher = kafkaPublisher;
        this.pcapFilePath = pcapFilePath;
    }

    @Override
    public void run() {
        File file = new File(pcapFilePath);
        if (!file.exists() || !file.isFile()) {
            logger.error("PCAP file not found: '{}'", pcapFilePath);
            return;
        }

        try {
            handle = Pcaps.openOffline(file.getAbsolutePath());

            PacketListener listener = packet -> {
                if (!running.get()) {
                    return;
                }
                try {
                    java.sql.Timestamp rawTs = handle.getTimestamp();
                    Instant packetTs = rawTs != null ? rawTs.toInstant() : Instant.now();
                    PacketRecord record = parsePacket(packet, packetTs);
                    if (record != null) {
                        kafkaPublisher.publish(record);
                    }
                } catch (Exception e) {
                    logger.warn("Error processing PCAP frame: {}", e.getMessage());
                }
            };

            handle.loop(-1, listener);

        } catch (PcapNativeException e) {
            logger.error("Error reading PCAP file: {}", e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            logger.error("Unexpected error in PcapFileProducer: {}", e.getMessage(), e);
        } finally {
            closeHandle();
            kafkaPublisher.flush();
        }
    }

    private PacketRecord parsePacket(Packet packet, Instant pcapTimestamp) {
        if (packet == null) {
            return null;
        }

        Instant timestamp = pcapTimestamp != null ? pcapTimestamp : Instant.now();
        int packetSize = packet.length();

        IpPacket ipPacket = packet.get(IpPacket.class);
        if (ipPacket == null) {
            return new PacketRecord(timestamp, "0.0.0.0", "0.0.0.0", "NON-IP", null, null, packetSize);
        }

        String srcIp = ipPacket.getHeader().getSrcAddr().getHostAddress();
        String dstIp = ipPacket.getHeader().getDstAddr().getHostAddress();
        String protocol = "OTHER";
        Integer srcPort = null;
        Integer dstPort = null;

        if (packet.contains(TcpPacket.class)) {
            protocol = "TCP";
            TcpPacket tcp = packet.get(TcpPacket.class);
            srcPort = tcp.getHeader().getSrcPort().valueAsInt();
            dstPort = tcp.getHeader().getDstPort().valueAsInt();
        } else if (packet.contains(UdpPacket.class)) {
            protocol = "UDP";
            UdpPacket udp = packet.get(UdpPacket.class);
            srcPort = udp.getHeader().getSrcPort().valueAsInt();
            dstPort = udp.getHeader().getDstPort().valueAsInt();
        } else if (packet.contains(IcmpV4CommonPacket.class) || packet.contains(IcmpV6CommonPacket.class)) {
            protocol = "ICMP";
        } else {
            protocol = ipPacket.getHeader().getProtocol().name();
        }

        return new PacketRecord(timestamp, srcIp, dstIp, protocol, srcPort, dstPort, packetSize);
    }

    public void stop() {
        running.set(false);
        closeHandle();
    }

    private void closeHandle() {
        if (handle != null && handle.isOpen()) {
            try {
                handle.breakLoop();
                handle.close();
            } catch (Exception ignored) {}
        }
    }
}
