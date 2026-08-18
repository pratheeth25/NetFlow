package com.ntanalyzer.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public class PacketRecord {

    @JsonProperty("timestamp")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    @JsonProperty("source_ip")
    private String sourceIp;

    @JsonProperty("destination_ip")
    private String destinationIp;

    @JsonProperty("protocol")
    private String protocol;

    @JsonProperty("source_port")
    private Integer sourcePort;

    @JsonProperty("destination_port")
    private Integer destinationPort;

    @JsonProperty("packet_size")
    private int packetSize;

    public PacketRecord() {
    }

    public PacketRecord(Instant timestamp, String sourceIp, String destinationIp, String protocol, 
                        Integer sourcePort, Integer destinationPort, int packetSize) {
        this.timestamp = timestamp != null ? timestamp : Instant.now();
        this.sourceIp = sourceIp != null ? sourceIp : "0.0.0.0";
        this.destinationIp = destinationIp != null ? destinationIp : "0.0.0.0";
        this.protocol = protocol != null ? protocol.toUpperCase() : "OTHER";
        this.sourcePort = sourcePort;
        this.destinationPort = destinationPort;
        this.packetSize = packetSize;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public String getSourceIp() {
        return sourceIp;
    }

    public void setSourceIp(String sourceIp) {
        this.sourceIp = sourceIp;
    }

    public String getDestinationIp() {
        return destinationIp;
    }

    public void setDestinationIp(String destinationIp) {
        this.destinationIp = destinationIp;
    }

    public String getProtocol() {
        return protocol;
    }

    public void setProtocol(String protocol) {
        this.protocol = protocol;
    }

    public Integer getSourcePort() {
        return sourcePort;
    }

    public void setSourcePort(Integer sourcePort) {
        this.sourcePort = sourcePort;
    }

    public Integer getDestinationPort() {
        return destinationPort;
    }

    public void setDestinationPort(Integer destinationPort) {
        this.destinationPort = destinationPort;
    }

    public int getPacketSize() {
        return packetSize;
    }

    public void setPacketSize(int packetSize) {
        this.packetSize = packetSize;
    }

    public Instant getTs() {
        return timestamp;
    }

    public String getSrcIp() {
        return sourceIp;
    }

    public String getDstIp() {
        return destinationIp;
    }

    public Integer getSrcPort() {
        return sourcePort;
    }

    public Integer getDstPort() {
        return destinationPort;
    }
}
