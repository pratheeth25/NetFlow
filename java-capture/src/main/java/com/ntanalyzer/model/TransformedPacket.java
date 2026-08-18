package com.ntanalyzer.model;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

public class TransformedPacket {

    private final Instant timestamp;
    private final String sourceIp;
    private final String destinationIp;
    private final String protocol;
    private final Integer sourcePort;
    private final Integer destinationPort;
    private final int packetSize;
    private final String communicationPair;
    private final Instant timeBucket;
    private final String packetSizeCategory;

    public TransformedPacket(Instant timestamp, String sourceIp, String destinationIp, String protocol,
                             Integer sourcePort, Integer destinationPort, int packetSize,
                             String communicationPair, Instant timeBucket, String packetSizeCategory) {
        this.timestamp = timestamp;
        this.sourceIp = sourceIp;
        this.destinationIp = destinationIp;
        this.protocol = protocol;
        this.sourcePort = sourcePort;
        this.destinationPort = destinationPort;
        this.packetSize = packetSize;
        this.communicationPair = communicationPair;
        this.timeBucket = timeBucket;
        this.packetSizeCategory = packetSizeCategory;
    }

    public static TransformedPacket from(PacketRecord raw) {
        Instant ts = raw.getTimestamp() != null ? raw.getTimestamp() : Instant.now();
        String src = raw.getSourceIp() != null ? raw.getSourceIp().trim() : "0.0.0.0";
        String dst = raw.getDestinationIp() != null ? raw.getDestinationIp().trim() : "0.0.0.0";
        String proto = raw.getProtocol() != null ? raw.getProtocol().trim().toUpperCase() : "OTHER";
        int size = Math.max(0, raw.getPacketSize());

        String commPair = src.compareTo(dst) <= 0 ? src + " <-> " + dst : dst + " <-> " + src;
        Instant bucket = ts.truncatedTo(ChronoUnit.MINUTES);

        String sizeCategory;
        if (size < 128) {
            sizeCategory = "Small (<128B)";
        } else if (size <= 1024) {
            sizeCategory = "Medium (128-1024B)";
        } else {
            sizeCategory = "Large (>1024B)";
        }

        return new TransformedPacket(
                ts,
                src,
                dst,
                proto,
                raw.getSourcePort(),
                raw.getDestinationPort(),
                size,
                commPair,
                bucket,
                sizeCategory
        );
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public String getSourceIp() {
        return sourceIp;
    }

    public String getDestinationIp() {
        return destinationIp;
    }

    public String getProtocol() {
        return protocol;
    }

    public Integer getSourcePort() {
        return sourcePort;
    }

    public Integer getDestinationPort() {
        return destinationPort;
    }

    public int getPacketSize() {
        return packetSize;
    }

    public String getCommunicationPair() {
        return communicationPair;
    }

    public Instant getTimeBucket() {
        return timeBucket;
    }

    public String getPacketSizeCategory() {
        return packetSizeCategory;
    }
}
