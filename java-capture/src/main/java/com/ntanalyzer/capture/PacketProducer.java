package com.ntanalyzer.capture;

import com.ntanalyzer.db.DbConfig;
import com.ntanalyzer.kafka.KafkaPacketPublisher;
import com.ntanalyzer.model.PacketRecord;
import org.pcap4j.core.PacketListener;
import org.pcap4j.core.PcapHandle;
import org.pcap4j.core.PcapNativeException;
import org.pcap4j.core.PcapNetworkInterface;
import org.pcap4j.core.Pcaps;
import org.pcap4j.packet.IcmpV4CommonPacket;
import org.pcap4j.packet.IcmpV6CommonPacket;
import org.pcap4j.packet.IpPacket;
import org.pcap4j.packet.Packet;
import org.pcap4j.packet.TcpPacket;
import org.pcap4j.packet.UdpPacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public class PacketProducer implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(PacketProducer.class);

    private static final int SNAPLEN = 65536;
    private static final int READ_TIMEOUT_MS = 50;

    private final KafkaPacketPublisher kafkaPublisher;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private PcapHandle handle;

    public PacketProducer(KafkaPacketPublisher kafkaPublisher) {
        this.kafkaPublisher = kafkaPublisher;
    }

    @Override
    public void run() {
        try {
            PcapNetworkInterface nif = selectNetworkInterface();
            if (nif == null) {
                logger.error("No suitable network interface found for live capture.");
                return;
            }

            handle = nif.openLive(SNAPLEN, PcapNetworkInterface.PromiscuousMode.PROMISCUOUS, READ_TIMEOUT_MS);

            PacketListener listener = packet -> {
                if (!running.get()) {
                    return;
                }
                try {
                    PacketRecord record = parsePacket(packet);
                    if (record != null) {
                        kafkaPublisher.publish(record);
                    }
                } catch (Exception e) {
                    logger.warn("Error processing live packet: {}", e.getMessage());
                }
            };

            while (running.get() && handle.isOpen()) {
                try {
                    handle.loop(10, listener);
                } catch (InterruptedException e) {
                    break;
                }
            }

        } catch (PcapNativeException e) {
            logger.error("Pcap native error: {}", e.getMessage());
        } catch (Exception e) {
            logger.error("Unexpected error in live PacketProducer: {}", e.getMessage(), e);
        } finally {
            closeHandle();
        }
    }

    private PacketRecord parsePacket(Packet packet) {
        if (packet == null) {
            return null;
        }

        Instant timestamp = Instant.now();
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

    private PcapNetworkInterface selectNetworkInterface() throws PcapNativeException {
        List<PcapNetworkInterface> allDevs = Pcaps.findAllDevs();
        if (allDevs == null || allDevs.isEmpty()) {
            return null;
        }

        String targetInterface = DbConfig.getCaptureInterface();
        if (!targetInterface.isBlank()) {
            for (PcapNetworkInterface dev : allDevs) {
                if (dev.getName().equalsIgnoreCase(targetInterface) || 
                    (dev.getDescription() != null && dev.getDescription().toLowerCase().contains(targetInterface.toLowerCase()))) {
                    return dev;
                }
                for (var addr : dev.getAddresses()) {
                    if (addr.getAddress() != null && addr.getAddress().getHostAddress().equalsIgnoreCase(targetInterface)) {
                        return dev;
                    }
                }
            }
        }

        for (PcapNetworkInterface dev : allDevs) {
            String desc = dev.getDescription() != null ? dev.getDescription().toLowerCase() : "";
            boolean isVirtual = desc.contains("hyper-v") || desc.contains("virtual") || 
                                desc.contains("bluetooth") || desc.contains("tap") || 
                                desc.contains("miniport") || desc.contains("loopback");
            
            if (!dev.isLoopBack() && !isVirtual && dev.getAddresses() != null && !dev.getAddresses().isEmpty()) {
                return dev;
            }
        }

        for (PcapNetworkInterface dev : allDevs) {
            if (!dev.isLoopBack() && dev.getAddresses() != null && !dev.getAddresses().isEmpty()) {
                return dev;
            }
        }

        for (PcapNetworkInterface dev : allDevs) {
            if (!dev.isLoopBack()) {
                return dev;
            }
        }

        return allDevs.get(0);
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
