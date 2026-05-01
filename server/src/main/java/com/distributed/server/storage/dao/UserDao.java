package com.distributed.server.storage.dao;

import com.distributed.common.model.User;
import com.distributed.common.model.UserRole;
import com.distributed.common.util.IdGenerator;
import com.distributed.common.util.SecurityUtil;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class UserDao {
    private static final Logger logger = LogManager.getLogger(UserDao.class);
    private final DataSourceManager dataSourceManager;

    public UserDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public User createUser(String username, String password, UserRole role) throws SQLException {
        String sql = """
            INSERT INTO users (user_id, username, password, role, is_active, create_time)
            VALUES (?, ?, ?, ?, 1, CURRENT_TIMESTAMP)
            """;
        
        String userId = IdGenerator.generateId();
        String encryptedPassword = SecurityUtil.encryptPassword(password);
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            stmt.setString(2, username);
            stmt.setString(3, encryptedPassword);
            stmt.setString(4, role.name());
            
            int affectedRows = stmt.executeUpdate();
            
            if (affectedRows == 0) {
                throw new SQLException("创建用户失败，没有行被插入");
            }
            
            User user = new User();
            user.setUserId(userId);
            user.setUsername(username);
            user.setPassword(encryptedPassword);
            user.setRole(role);
            user.setActive(true);
            
            logger.info("用户创建成功: " + username);
            return user;
            
        } catch (SQLException e) {
            logger.error("创建用户失败: " + username, e);
            throw e;
        }
    }

    public Optional<User> findById(String userId) throws SQLException {
        String sql = "SELECT * FROM users WHERE user_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToUser(rs));
                }
            }
            return Optional.empty();
        }
    }

    public Optional<User> findByUsername(String username) throws SQLException {
        String sql = "SELECT * FROM users WHERE username = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, username);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToUser(rs));
                }
            }
            return Optional.empty();
        }
    }

    public List<User> findAll() throws SQLException {
        String sql = "SELECT * FROM users ORDER BY create_time DESC";
        List<User> users = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            
            while (rs.next()) {
                users.add(mapResultSetToUser(rs));
            }
        }
        return users;
    }

    public boolean update(User user) throws SQLException {
        String sql = """
            UPDATE users SET 
                username = ?, 
                password = ?, 
                role = ?, 
                is_active = ?, 
                last_login_time = ?
            WHERE user_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, user.getUsername());
            stmt.setString(2, user.getPassword());
            stmt.setString(3, user.getRole().name());
            stmt.setInt(4, user.isActive() ? 1 : 0);
            
            if (user.getLastLoginTime() != null) {
                stmt.setTimestamp(5, Timestamp.valueOf(user.getLastLoginTime()));
            } else {
                stmt.setNull(5, Types.TIMESTAMP);
            }
            
            stmt.setString(6, user.getUserId());
            
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean delete(String userId) throws SQLException {
        String sql = "DELETE FROM users WHERE user_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean existsByUsername(String username) throws SQLException {
        String sql = "SELECT COUNT(*) FROM users WHERE username = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, username);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1) > 0;
                }
            }
            return false;
        }
    }

    public boolean verifyPassword(String username, String plainPassword) throws SQLException {
        Optional<User> userOpt = findByUsername(username);
        if (userOpt.isEmpty()) {
            return false;
        }
        
        User user = userOpt.get();
        return SecurityUtil.verifyPassword(plainPassword, user.getPassword());
    }

    private User mapResultSetToUser(ResultSet rs) throws SQLException {
        User user = new User();
        user.setUserId(rs.getString("user_id"));
        user.setUsername(rs.getString("username"));
        user.setPassword(rs.getString("password"));
        user.setRole(UserRole.valueOf(rs.getString("role")));
        user.setActive(rs.getInt("is_active") == 1);
        
        Timestamp createTime = rs.getTimestamp("create_time");
        if (createTime != null) {
            user.setCreateTime(createTime.toLocalDateTime());
        }
        
        Timestamp lastLoginTime = rs.getTimestamp("last_login_time");
        if (lastLoginTime != null) {
            user.setLastLoginTime(lastLoginTime.toLocalDateTime());
        }
        
        return user;
    }
}
