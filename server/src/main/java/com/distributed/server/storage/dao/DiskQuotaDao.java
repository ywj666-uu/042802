package com.distributed.server.storage.dao;

import com.distributed.common.model.DiskQuota;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class DiskQuotaDao {
    private static final Logger logger = LogManager.getLogger(DiskQuotaDao.class);
    private final DataSourceManager dataSourceManager;
    
    private static final long DEFAULT_QUOTA = 10L * 1024 * 1024 * 1024;

    public DiskQuotaDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public DiskQuota createQuota(String userId, long totalQuota) throws SQLException {
        String sql = """
            INSERT INTO disk_quotas (quota_id, user_id, total_quota, used_space, 
                create_time, update_time)
            VALUES (?, ?, ?, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """;
        
        String quotaId = IdGenerator.generateId();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, quotaId);
            stmt.setString(2, userId);
            stmt.setLong(3, totalQuota > 0 ? totalQuota : DEFAULT_QUOTA);
            
            int affectedRows = stmt.executeUpdate();
            
            if (affectedRows == 0) {
                throw new SQLException("创建磁盘配额失败，没有行被插入");
            }
            
            DiskQuota quota = new DiskQuota();
            quota.setQuotaId(quotaId);
            quota.setUserId(userId);
            quota.setTotalQuota(totalQuota > 0 ? totalQuota : DEFAULT_QUOTA);
            quota.setUsedSpace(0);
            
            logger.info("磁盘配额创建成功: userId=" + userId + ", quota=" + totalQuota);
            return quota;
            
        } catch (SQLException e) {
            logger.error("创建磁盘配额失败", e);
            throw e;
        }
    }

    public Optional<DiskQuota> findByUserId(String userId) throws SQLException {
        String sql = "SELECT * FROM disk_quotas WHERE user_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToDiskQuota(rs));
                }
            }
            return Optional.empty();
        }
    }

    public DiskQuota getOrCreateQuota(String userId) throws SQLException {
        return getOrCreateQuota(userId, DEFAULT_QUOTA);
    }

    public DiskQuota getOrCreateQuota(String userId, long defaultQuota) throws SQLException {
        Optional<DiskQuota> quotaOpt = findByUserId(userId);
        if (quotaOpt.isPresent()) {
            return quotaOpt.get();
        }
        return createQuota(userId, defaultQuota);
    }

    public List<DiskQuota> findAll() throws SQLException {
        String sql = "SELECT * FROM disk_quotas ORDER BY update_time DESC";
        List<DiskQuota> quotas = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            
            while (rs.next()) {
                quotas.add(mapResultSetToDiskQuota(rs));
            }
        }
        return quotas;
    }

    public boolean updateTotalQuota(String userId, long totalQuota) throws SQLException {
        String sql = """
            UPDATE disk_quotas SET 
                total_quota = ?, 
                update_time = CURRENT_TIMESTAMP
            WHERE user_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setLong(1, totalQuota);
            stmt.setString(2, userId);
            
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean updateUsedSpace(String userId, long delta) throws SQLException {
        String sql = """
            UPDATE disk_quotas SET 
                used_space = MAX(0, used_space + ?), 
                update_time = CURRENT_TIMESTAMP
            WHERE user_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setLong(1, delta);
            stmt.setString(2, userId);
            
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean hasEnoughSpace(String userId, long requiredSpace) throws SQLException {
        String sql = """
            SELECT (total_quota - used_space) AS available
            FROM disk_quotas WHERE user_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    long available = rs.getLong("available");
                    return available >= requiredSpace;
                }
            }
            return true;
        }
    }

    public boolean delete(String userId) throws SQLException {
        String sql = "DELETE FROM disk_quotas WHERE user_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public long getUserUsedSpace(String userId) throws SQLException {
        Optional<DiskQuota> quotaOpt = findByUserId(userId);
        return quotaOpt.map(DiskQuota::getUsedSpace).orElse(0L);
    }

    private DiskQuota mapResultSetToDiskQuota(ResultSet rs) throws SQLException {
        DiskQuota quota = new DiskQuota();
        quota.setQuotaId(rs.getString("quota_id"));
        quota.setUserId(rs.getString("user_id"));
        quota.setTotalQuota(rs.getLong("total_quota"));
        quota.setUsedSpace(rs.getLong("used_space"));
        
        return quota;
    }
}
