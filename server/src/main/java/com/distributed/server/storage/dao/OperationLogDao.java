package com.distributed.server.storage.dao;

import com.distributed.common.model.OperationLog;
import com.distributed.common.model.OperationType;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class OperationLogDao {
    private static final Logger logger = LogManager.getLogger(OperationLogDao.class);
    private final DataSourceManager dataSourceManager;
    
    private static final int MAX_LOGS = 10000;
    private static final int CLEANUP_BATCH = 5000;

    public OperationLogDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public OperationLog createLog(OperationLog log) throws SQLException {
        String sql = """
            INSERT INTO operation_logs (log_id, user_id, username, operation_type, 
                target_file_id, target_file_name, description, is_success, 
                error_message, operation_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            """;
        
        String logId = log.getLogId() != null ? log.getLogId() : IdGenerator.generateId();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, logId);
            stmt.setString(2, log.getUserId());
            stmt.setString(3, log.getUsername());
            stmt.setString(4, log.getOperationType() != null ? 
                log.getOperationType().name() : null);
            stmt.setString(5, log.getTargetFileId());
            stmt.setString(6, log.getTargetFileName());
            stmt.setString(7, log.getDescription());
            stmt.setInt(8, log.isSuccess() ? 1 : 0);
            stmt.setString(9, log.getErrorMessage());
            
            stmt.executeUpdate();
            log.setLogId(logId);
            
            cleanupOldLogs();
            return log;
            
        } catch (SQLException e) {
            logger.error("创建操作日志失败", e);
            throw e;
        }
    }

    public Optional<OperationLog> findById(String logId) throws SQLException {
        String sql = "SELECT * FROM operation_logs WHERE log_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, logId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToOperationLog(rs));
                }
            }
            return Optional.empty();
        }
    }

    public List<OperationLog> findByUserId(String userId) throws SQLException {
        String sql = """
            SELECT * FROM operation_logs 
            WHERE user_id = ? 
            ORDER BY operation_time DESC
            LIMIT 1000
            """;
        List<OperationLog> logs = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    logs.add(mapResultSetToOperationLog(rs));
                }
            }
        }
        return logs;
    }

    public List<OperationLog> findAll(int limit) throws SQLException {
        String sql = """
            SELECT * FROM operation_logs 
            ORDER BY operation_time DESC
            LIMIT ?
            """;
        List<OperationLog> logs = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setInt(1, limit);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    logs.add(mapResultSetToOperationLog(rs));
                }
            }
        }
        return logs;
    }

    public List<OperationLog> filterLogs(String userId, String operationType, Boolean success) throws SQLException {
        StringBuilder sql = new StringBuilder("SELECT * FROM operation_logs WHERE 1=1");
        List<Object> params = new ArrayList<>();
        
        if (userId != null && !userId.isEmpty()) {
            sql.append(" AND user_id = ?");
            params.add(userId);
        }
        
        if (operationType != null && !operationType.isEmpty()) {
            sql.append(" AND operation_type = ?");
            params.add(operationType);
        }
        
        if (success != null) {
            sql.append(" AND is_success = ?");
            params.add(success ? 1 : 0);
        }
        
        sql.append(" ORDER BY operation_time DESC LIMIT 1000");
        
        List<OperationLog> logs = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql.toString())) {
            
            for (int i = 0; i < params.size(); i++) {
                stmt.setObject(i + 1, params.get(i));
            }
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    logs.add(mapResultSetToOperationLog(rs));
                }
            }
        }
        return logs;
    }

    private void cleanupOldLogs() throws SQLException {
        String countSql = "SELECT COUNT(*) FROM operation_logs";
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(countSql)) {
            
            if (rs.next() && rs.getInt(1) > MAX_LOGS) {
                String deleteSql = """
                    DELETE FROM operation_logs 
                    WHERE log_id IN (
                        SELECT log_id FROM operation_logs 
                        ORDER BY operation_time ASC 
                        LIMIT ?
                    )
                    """;
                
                try (PreparedStatement deleteStmt = conn.prepareStatement(deleteSql)) {
                    deleteStmt.setInt(1, CLEANUP_BATCH);
                    deleteStmt.executeUpdate();
                    logger.info("已清理 " + CLEANUP_BATCH + " 条旧操作日志");
                }
            }
        }
    }

    private OperationLog mapResultSetToOperationLog(ResultSet rs) throws SQLException {
        OperationLog log = new OperationLog();
        log.setLogId(rs.getString("log_id"));
        log.setUserId(rs.getString("user_id"));
        log.setUsername(rs.getString("username"));
        
        String typeStr = rs.getString("operation_type");
        if (typeStr != null) {
            try {
                log.setOperationType(OperationType.valueOf(typeStr));
            } catch (IllegalArgumentException e) {
                logger.warn("未知的操作类型: " + typeStr);
            }
        }
        
        log.setTargetFileId(rs.getString("target_file_id"));
        log.setTargetFileName(rs.getString("target_file_name"));
        log.setDescription(rs.getString("description"));
        log.setSuccess(rs.getInt("is_success") == 1);
        log.setErrorMessage(rs.getString("error_message"));
        
        Timestamp operationTime = rs.getTimestamp("operation_time");
        if (operationTime != null) {
            log.setOperationTime(operationTime.toLocalDateTime());
        }
        
        return log;
    }
}
