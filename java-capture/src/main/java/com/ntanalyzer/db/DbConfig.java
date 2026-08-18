package com.ntanalyzer.db;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class DbConfig {

    private static final Logger logger = LoggerFactory.getLogger(DbConfig.class);
    private static final Map<String, String> envMap = new HashMap<>();

    static {
        loadDotEnv(new File(".env"));
        loadDotEnv(new File("../.env"));
    }

    private static void loadDotEnv(File envFile) {
        if (envFile.exists() && envFile.isFile()) {
            try (BufferedReader reader = new BufferedReader(new FileReader(envFile))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    line = line.trim();
                    if (line.isEmpty() || line.startsWith("#")) {
                        continue;
                    }
                    int eqIdx = line.indexOf('=');
                    if (eqIdx > 0) {
                        String key = line.substring(0, eqIdx).trim();
                        String value = line.substring(eqIdx + 1).trim();
                        if ((value.startsWith("\"") && value.endsWith("\"")) ||
                            (value.startsWith("'") && value.endsWith("'"))) {
                            value = value.substring(1, value.length() - 1);
                        }
                        envMap.putIfAbsent(key, value);
                    }
                }
            } catch (IOException e) {
                logger.warn("Could not read .env file at {}: {}", envFile.getPath(), e.getMessage());
            }
        }
    }

    public static String get(String key, String defaultValue) {
        String sysEnv = System.getenv(key);
        if (sysEnv != null && !sysEnv.isBlank()) {
            return sysEnv;
        }
        String fileEnv = envMap.get(key);
        if (fileEnv != null && !fileEnv.isBlank()) {
            return fileEnv;
        }
        return defaultValue;
    }

    public static String getKafkaBootstrapServers() {
        return get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    }

    public static String getKafkaTopic() {
        return get("KAFKA_TOPIC", "network-packets");
    }

    public static String getKafkaConsumerGroup() {
        return get("KAFKA_CONSUMER_GROUP", "traffic-etl-group");
    }

    public static String getDbHost() {
        String host = get("POSTGRES_HOST", null);
        return host != null ? host : get("DB_HOST", "localhost");
    }

    public static int getDbPort() {
        String port = get("POSTGRES_PORT", null);
        if (port == null) {
            port = get("DB_PORT", "5433");
        }
        return Integer.parseInt(port);
    }

    public static String getDbName() {
        String name = get("POSTGRES_DB", null);
        return name != null ? name : get("DB_NAME", "traffic");
    }

    public static String getDbUser() {
        String user = get("POSTGRES_USER", null);
        return user != null ? user : get("DB_USER", "postgres");
    }

    public static String getDbPassword() {
        String pass = get("POSTGRES_PASSWORD", null);
        return pass != null ? pass : get("DB_PASSWORD", "postgres");
    }

    public static String getJdbcUrl() {
        return String.format("jdbc:postgresql://%s:%d/%s", getDbHost(), getDbPort(), getDbName());
    }

    public static String getInputMode() {
        String mode = get("INPUT_MODE", null);
        String syntheticFlag = get("SYNTHETIC_MODE", null);

        if ("false".equalsIgnoreCase(syntheticFlag) && (mode == null || "synthetic".equalsIgnoreCase(mode))) {
            return "live";
        }

        if (mode != null && !mode.isBlank()) {
            return mode.toLowerCase().trim();
        }

        if ("false".equalsIgnoreCase(syntheticFlag)) {
            return "live";
        }

        return "synthetic";
    }

    public static boolean isSyntheticMode() {
        return "synthetic".equalsIgnoreCase(getInputMode());
    }

    public static String getCaptureInterface() {
        return get("CAPTURE_INTERFACE", "");
    }

    public static String getPcapFilePath() {
        return get("PCAP_FILE_PATH", "samples/sample_traffic.pcap");
    }

    public static int getBatchSize() {
        return Integer.parseInt(get("BATCH_SIZE", "50"));
    }

    public static long getFlushIntervalMs() {
        return Long.parseLong(get("FLUSH_INTERVAL_MS", "1000"));
    }
}
