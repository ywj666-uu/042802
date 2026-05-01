package com.distributed.server.storage;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

public class DataSourceManager {
    private static final Logger logger = LogManager.getLogger(DataSourceManager.class);
    private static DataSourceManager instance;
    
    private final String dbPath;
    private final String dbUrl;
    private Connection connection;
    
    private static final String DB_DIR = "./data";
    private static final String DB_NAME = "file_sharing.db";

    private DataSourceManager(String dbPath) {
        this.dbPath = dbPath;
        this.dbUrl = "jdbc:sqlite:" + dbPath;
        initializeDatabase();
    }

    public static synchronized DataSourceManager getInstance() {
        return getInstance(DB_DIR + File.separator + DB_NAME);
    }

    public static synchronized DataSourceManager getInstance(String dbPath) {
        if (instance == null) {
            instance = new DataSourceManager(dbPath);
        }
        return instance;
    }

    private void initializeDatabase() {
        try {
            Class.forName("org.sqlite.JDBC");
            
            File dbFile = new File(dbPath);
            File parentDir = dbFile.getParentFile();
            if (parentDir != null && !parentDir.exists()) {
                parentDir.mkdirs();
            }
            
            connection = DriverManager.getConnection(dbUrl);
            connection.setAutoCommit(true);
            
            createTables();
            
            logger.info("SQLite数据库初始化成功: " + dbPath);
            
        } catch (ClassNotFoundException e) {
            logger.error("SQLite JDBC驱动未找到", e);
            throw new RuntimeException("SQLite JDBC驱动未找到", e);
        } catch (SQLException e) {
            logger.error("数据库初始化失败", e);
            throw new RuntimeException("数据库初始化失败", e);
        }
    }

    private void createTables() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            
            stmt.execute("PRAGMA journal_mode=WAL");
            stmt.execute("PRAGMA synchronous=NORMAL");
            stmt.execute("PRAGMA foreign_keys=ON");
            
            String createUsersTable = """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    username TEXT UNIQUE NOT NULL,
                    password TEXT NOT NULL,
                    role TEXT NOT NULL DEFAULT 'NORMAL',
                    is_active INTEGER NOT NULL DEFAULT 1,
                    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_login_time TIMESTAMP
                )
                """;
            stmt.execute(createUsersTable);
            
            String createFilesTable = """
                CREATE TABLE IF NOT EXISTS files (
                    file_id TEXT PRIMARY KEY,
                    file_name TEXT NOT NULL,
                    file_type TEXT,
                    file_size INTEGER NOT NULL DEFAULT 0,
                    file_path TEXT NOT NULL,
                    owner_id TEXT NOT NULL,
                    category TEXT,
                    description TEXT,
                    is_public INTEGER NOT NULL DEFAULT 0,
                    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_modify_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (owner_id) REFERENCES users(user_id) ON DELETE CASCADE
                )
                """;
            stmt.execute(createFilesTable);
            
            String createPermissionsTable = """
                CREATE TABLE IF NOT EXISTS permissions (
                    permission_id TEXT PRIMARY KEY,
                    file_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    permission_type TEXT NOT NULL DEFAULT 'READ',
                    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (file_id) REFERENCES files(file_id) ON DELETE CASCADE,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    UNIQUE(file_id, user_id)
                )
                """;
            stmt.execute(createPermissionsTable);
            
            String createShareLinksTable = """
                CREATE TABLE IF NOT EXISTS share_links (
                    link_id TEXT PRIMARY KEY,
                    file_id TEXT NOT NULL,
                    share_code TEXT UNIQUE NOT NULL,
                    creator_id TEXT NOT NULL,
                    max_downloads INTEGER NOT NULL DEFAULT 0,
                    download_count INTEGER NOT NULL DEFAULT 0,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    expire_time TIMESTAMP,
                    FOREIGN KEY (file_id) REFERENCES files(file_id) ON DELETE CASCADE,
                    FOREIGN KEY (creator_id) REFERENCES users(user_id) ON DELETE CASCADE
                )
                """;
            stmt.execute(createShareLinksTable);
            
            String createDiskQuotasTable = """
                CREATE TABLE IF NOT EXISTS disk_quotas (
                    quota_id TEXT PRIMARY KEY,
                    user_id TEXT UNIQUE NOT NULL,
                    total_quota INTEGER NOT NULL DEFAULT 10737418240,
                    used_space INTEGER NOT NULL DEFAULT 0,
                    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
                )
                """;
            stmt.execute(createDiskQuotasTable);
            
            String createOperationLogsTable = """
                CREATE TABLE IF NOT EXISTS operation_logs (
                    log_id TEXT PRIMARY KEY,
                    user_id TEXT,
                    username TEXT,
                    operation_type TEXT NOT NULL,
                    target_file_id TEXT,
                    target_file_name TEXT,
                    description TEXT,
                    is_success INTEGER NOT NULL DEFAULT 1,
                    error_message TEXT,
                    operation_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE SET NULL
                )
                """;
            stmt.execute(createOperationLogsTable);
            
            String createTransferSessionsTable = """
                CREATE TABLE IF NOT EXISTS transfer_sessions (
                    session_id TEXT PRIMARY KEY,
                    file_id TEXT,
                    file_name TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    transfer_type TEXT NOT NULL,
                    total_size INTEGER NOT NULL,
                    transferred_size INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    server_address TEXT,
                    server_port INTEGER,
                    block_size INTEGER NOT NULL DEFAULT 65536,
                    total_blocks INTEGER,
                    received_blocks TEXT,
                    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (file_id) REFERENCES files(file_id) ON DELETE SET NULL,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
                )
                """;
            stmt.execute(createTransferSessionsTable);
            
            String createIndexUsersUsername = "CREATE INDEX IF NOT EXISTS idx_users_username ON users(username)";
            stmt.execute(createIndexUsersUsername);
            
            String createIndexFilesOwner = "CREATE INDEX IF NOT EXISTS idx_files_owner ON files(owner_id)";
            stmt.execute(createIndexFilesOwner);
            
            String createIndexFilesName = "CREATE INDEX IF NOT EXISTS idx_files_name ON files(file_name)";
            stmt.execute(createIndexFilesName);
            
            String createIndexFilesCategory = "CREATE INDEX IF NOT EXISTS idx_files_category ON files(category)";
            stmt.execute(createIndexFilesCategory);
            
            String createIndexShareLinksCode = "CREATE INDEX IF NOT EXISTS idx_share_links_code ON share_links(share_code)";
            stmt.execute(createIndexShareLinksCode);
            
            String createIndexLogsUser = "CREATE INDEX IF NOT EXISTS idx_logs_user ON operation_logs(user_id)";
            stmt.execute(createIndexLogsUser);
            
            String createIndexLogsTime = "CREATE INDEX IF NOT EXISTS idx_logs_time ON operation_logs(operation_time)";
            stmt.execute(createIndexLogsTime);
            
            logger.info("所有数据库表和索引创建成功");
            
        } catch (SQLException e) {
            logger.error("创建数据库表失败", e);
            throw e;
        }
    }

    public Connection getConnection() throws SQLException {
        if (connection == null || connection.isClosed()) {
            connection = DriverManager.getConnection(dbUrl);
            connection.setAutoCommit(true);
        }
        return connection;
    }

    public void close() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
                logger.info("数据库连接已关闭");
            }
        } catch (SQLException e) {
            logger.error("关闭数据库连接失败", e);
        }
    }

    public void beginTransaction() throws SQLException {
        getConnection().setAutoCommit(false);
    }

    public void commit() throws SQLException {
        Connection conn = getConnection();
        conn.commit();
        conn.setAutoCommit(true);
    }

    public void rollback() {
        try {
            Connection conn = getConnection();
            conn.rollback();
            conn.setAutoCommit(true);
        } catch (SQLException e) {
            logger.error("回滚事务失败", e);
        }
    }
}
