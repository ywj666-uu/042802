package com.distributed.server.storage.dao;

import com.distributed.common.model.DiskUsageHistory;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

public class DiskUsageHistoryDao {
    private static final Logger logger = LogManager.getLogger(DiskUsageHistoryDao.class);
    
    private final DataSourceManager dataSourceManager;

    public DiskUsageHistoryDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
        createTable();
    }

    private void createTable() {
        String createTableSql = """
            CREATE TABLE IF NOT EXISTS disk_usage_history (
                history_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                used_space INTEGER NOT NULL DEFAULT 0,
                quota_limit INTEGER NOT NULL DEFAULT 0,
                timestamp INTEGER NOT NULL,
                operation_type TEXT,
                change_amount INTEGER DEFAULT 0,
                file_id TEXT,
                file_name TEXT,
                create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
            )
            """;
        
        String createIndexSql1 = "CREATE INDEX IF NOT EXISTS idx_disk_usage_user ON disk_usage_history(user_id)";
        String createIndexSql2 = "CREATE INDEX IF NOT EXISTS idx_disk_usage_time ON disk_usage_history(timestamp)";
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement()) {
            
            stmt.execute(createTableSql);
            stmt.execute(createIndexSql1);
            stmt.execute(createIndexSql2);
            
            logger.debug("磁盘使用历史表初始化成功");
            
        } catch (SQLException e) {
            logger.error("创建磁盘使用历史表失败", e);
        }
    }

    public void recordUsage(DiskUsageHistory history) throws SQLException {
        String sql = """
            INSERT INTO disk_usage_history 
            (history_id, user_id, used_space, quota_limit, timestamp, 
             operation_type, change_amount, file_id, file_name)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;
        
        String historyId = history.getHistoryId() != null ? 
            history.getHistoryId() : "HIS_" + IdGenerator.generateId();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, historyId);
            stmt.setString(2, history.getUserId());
            stmt.setLong(3, history.getUsedSpace());
            stmt.setLong(4, history.getQuotaLimit());
            stmt.setLong(5, history.getTimestamp());
            stmt.setString(6, history.getOperationType());
            stmt.setLong(7, history.getChangeAmount());
            stmt.setString(8, history.getFileId());
            stmt.setString(9, history.getFileName());
            
            stmt.executeUpdate();
            
            logger.debug("磁盘使用记录已保存: userId=" + history.getUserId() + 
                        ", usedSpace=" + history.getUsedSpace());
            
        } catch (SQLException e) {
            logger.error("记录磁盘使用失败", e);
            throw e;
        }
    }

    public List<DiskUsageHistory> getUserHistory(String userId, int limit) throws SQLException {
        List<DiskUsageHistory> history = new ArrayList<>();
        
        String sql = """
            SELECT * FROM disk_usage_history 
            WHERE user_id = ? 
            ORDER BY timestamp DESC 
            LIMIT ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            stmt.setInt(2, limit);
            
            ResultSet rs = stmt.executeQuery();
            
            while (rs.next()) {
                history.add(mapResultSetToHistory(rs));
            }
            
        } catch (SQLException e) {
            logger.error("获取用户历史失败", e);
            throw e;
        }
        
        return history;
    }

    public List<DiskUsageHistory> getUserHistoryInRange(String userId, 
                                                         long startTime, 
                                                         long endTime) throws SQLException {
        List<DiskUsageHistory> history = new ArrayList<>();
        
        String sql = """
            SELECT * FROM disk_usage_history 
            WHERE user_id = ? AND timestamp >= ? AND timestamp <= ?
            ORDER BY timestamp ASC
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            stmt.setLong(2, startTime);
            stmt.setLong(3, endTime);
            
            ResultSet rs = stmt.executeQuery();
            
            while (rs.next()) {
                history.add(mapResultSetToHistory(rs));
            }
            
        } catch (SQLException e) {
            logger.error("获取用户历史范围失败", e);
            throw e;
        }
        
        return history;
    }

    public List<DiskUsageHistory> getDailyHistory(String userId, int days) throws SQLException {
        long now = System.currentTimeMillis();
        long startTime = now - (long) days * 24 * 60 * 60 * 1000;
        return getUserHistoryInRange(userId, startTime, now);
    }

    public long getTotalUploadInPeriod(String userId, long startTime, long endTime) throws SQLException {
        String sql = """
            SELECT SUM(change_amount) as total 
            FROM disk_usage_history 
            WHERE user_id = ? AND timestamp >= ? AND timestamp <= ? 
              AND operation_type = 'UPLOAD'
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            stmt.setLong(2, startTime);
            stmt.setLong(3, endTime);
            
            ResultSet rs = stmt.executeQuery();
            
            if (rs.next()) {
                return rs.getLong("total");
            }
            
            return 0;
            
        } catch (SQLException e) {
            logger.error("计算上传总量失败", e);
            return 0;
        }
    }

    public long getTotalDeleteInPeriod(String userId, long startTime, long endTime) throws SQLException {
        String sql = """
            SELECT SUM(ABS(change_amount)) as total 
            FROM disk_usage_history 
            WHERE user_id = ? AND timestamp >= ? AND timestamp <= ? 
              AND operation_type = 'DELETE'
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            stmt.setLong(2, startTime);
            stmt.setLong(3, endTime);
            
            ResultSet rs = stmt.executeQuery();
            
            if (rs.next()) {
                return rs.getLong("total");
            }
            
            return 0;
            
        } catch (SQLException e) {
            logger.error("计算删除总量失败", e);
            return 0;
        }
    }

    private DiskUsageHistory mapResultSetToHistory(ResultSet rs) throws SQLException {
        DiskUsageHistory history = new DiskUsageHistory();
        history.setHistoryId(rs.getString("history_id"));
        history.setUserId(rs.getString("user_id"));
        history.setUsedSpace(rs.getLong("used_space"));
        history.setQuotaLimit(rs.getLong("quota_limit"));
        history.setTimestamp(rs.getLong("timestamp"));
        history.setOperationType(rs.getString("operation_type"));
        history.setChangeAmount(rs.getLong("change_amount"));
        history.setFileId(rs.getString("file_id"));
        history.setFileName(rs.getString("file_name"));
        return history;
    }

    public void cleanupOldRecords(int daysToKeep) throws SQLException {
        long cutoffTime = System.currentTimeMillis() - (long) daysToKeep * 24 * 60 * 60 * 1000;
        
        String sql = "DELETE FROM disk_usage_history WHERE timestamp < ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setLong(1, cutoffTime);
            int deleted = stmt.executeUpdate();
            
            logger.info("清理旧的磁盘使用记录: 已删除 " + deleted + " 条记录");
            
        } catch (SQLException e) {
            logger.error("清理旧记录失败", e);
            throw e;
        }
    }
}
