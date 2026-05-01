package com.distributed.server.storage.dao;

import com.distributed.common.model.Permission;
import com.distributed.common.model.PermissionType;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class PermissionDao {
    private static final Logger logger = LogManager.getLogger(PermissionDao.class);
    private final DataSourceManager dataSourceManager;

    public PermissionDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public Permission createPermission(Permission permission) throws SQLException {
        String sql = """
            INSERT INTO permissions (permission_id, file_id, user_id, permission_type, create_time)
            VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(file_id, user_id) DO UPDATE SET 
                permission_type = excluded.permission_type
            """;
        
        String permissionId = permission.getPermissionId() != null ? 
            permission.getPermissionId() : IdGenerator.generateId();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, permissionId);
            stmt.setString(2, permission.getFileId());
            stmt.setString(3, permission.getUserId());
            stmt.setString(4, permission.getType().name());
            
            stmt.executeUpdate();
            permission.setPermissionId(permissionId);
            
            logger.info("权限创建/更新成功: fileId=" + permission.getFileId() + 
                ", userId=" + permission.getUserId() + 
                ", type=" + permission.getType());
            
            return permission;
            
        } catch (SQLException e) {
            logger.error("创建权限失败", e);
            throw e;
        }
    }

    public Optional<Permission> findByFileAndUser(String fileId, String userId) throws SQLException {
        String sql = "SELECT * FROM permissions WHERE file_id = ? AND user_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            stmt.setString(2, userId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToPermission(rs));
                }
            }
            return Optional.empty();
        }
    }

    public List<Permission> findByFileId(String fileId) throws SQLException {
        String sql = "SELECT * FROM permissions WHERE file_id = ?";
        List<Permission> permissions = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    permissions.add(mapResultSetToPermission(rs));
                }
            }
        }
        return permissions;
    }

    public List<Permission> findByUserId(String userId) throws SQLException {
        String sql = "SELECT * FROM permissions WHERE user_id = ?";
        List<Permission> permissions = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    permissions.add(mapResultSetToPermission(rs));
                }
            }
        }
        return permissions;
    }

    public boolean delete(String permissionId) throws SQLException {
        String sql = "DELETE FROM permissions WHERE permission_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, permissionId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean deleteByFileAndUser(String fileId, String userId) throws SQLException {
        String sql = "DELETE FROM permissions WHERE file_id = ? AND user_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            stmt.setString(2, userId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean canRead(String fileId, String userId) throws SQLException {
        Optional<Permission> permission = findByFileAndUser(fileId, userId);
        return permission.isPresent();
    }

    public boolean canWrite(String fileId, String userId) throws SQLException {
        Optional<Permission> permission = findByFileAndUser(fileId, userId);
        if (permission.isEmpty()) {
            return false;
        }
        PermissionType type = permission.get().getType();
        return type == PermissionType.WRITE || type == PermissionType.FULL;
    }

    private Permission mapResultSetToPermission(ResultSet rs) throws SQLException {
        Permission permission = new Permission();
        permission.setPermissionId(rs.getString("permission_id"));
        permission.setFileId(rs.getString("file_id"));
        permission.setUserId(rs.getString("user_id"));
        
        String typeStr = rs.getString("permission_type");
        if (typeStr != null) {
            permission.setType(PermissionType.valueOf(typeStr));
        }
        
        return permission;
    }
}
