package com.ntanalyzer.db;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

public class SchemaInitializer {

    private static final Logger logger = LoggerFactory.getLogger(SchemaInitializer.class);

    private static final String CREATE_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS packets (
            id                      BIGSERIAL PRIMARY KEY,
            timestamp               TIMESTAMPTZ NOT NULL,
            source_ip               INET NOT NULL,
            destination_ip          INET NOT NULL,
            protocol                TEXT NOT NULL,
            source_port             INTEGER,
            destination_port        INTEGER,
            packet_size             INTEGER NOT NULL,
            communication_pair      TEXT,
            time_bucket             TIMESTAMPTZ,
            packet_size_category    TEXT
        );
        """;

    private static final String[] MIGRATION_SQL = {
        "ALTER TABLE packets ADD COLUMN IF NOT EXISTS communication_pair TEXT;",
        "ALTER TABLE packets ADD COLUMN IF NOT EXISTS time_bucket TIMESTAMPTZ;",
        "ALTER TABLE packets ADD COLUMN IF NOT EXISTS packet_size_category TEXT;"
    };

    private static final String[] CREATE_INDEXES_SQL = {
        "CREATE INDEX IF NOT EXISTS idx_packets_timestamp   ON packets(timestamp);",
        "CREATE INDEX IF NOT EXISTS idx_packets_src_ip      ON packets(source_ip);",
        "CREATE INDEX IF NOT EXISTS idx_packets_dst_ip      ON packets(destination_ip);",
        "CREATE INDEX IF NOT EXISTS idx_packets_protocol    ON packets(protocol);",
        "CREATE INDEX IF NOT EXISTS idx_packets_comm_pair   ON packets(communication_pair);",
        "CREATE INDEX IF NOT EXISTS idx_packets_time_bucket ON packets(time_bucket);"
    };

    public static void initialize() throws SQLException {
        String url = DbConfig.getJdbcUrl();
        String user = DbConfig.getDbUser();
        String password = DbConfig.getDbPassword();

        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement stmt = conn.createStatement()) {
            
            stmt.execute(CREATE_TABLE_SQL);

            for (String mig : MIGRATION_SQL) {
                try {
                    stmt.execute(mig);
                } catch (SQLException ignored) {}
            }

            for (String indexSql : CREATE_INDEXES_SQL) {
                stmt.execute(indexSql);
            }
        }
    }
}
