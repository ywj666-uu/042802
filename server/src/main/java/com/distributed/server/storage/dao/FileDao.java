package com.distributed.server.storage.dao;

import com.distributed.common.model.FileCategory;
import com.distributed.common.model.FileMetadata;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class FileDao {
    private static final Logger logger = LogManager.getLogger(FileDao.class);
    private final DataSourceManager dataSourceManager;

    public FileDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public FileMetadata createFile(FileMetadata file) throws SQLException {
        String sql = """
            INSERT INTO files (file_id, file_name, file_type, file_size, file_path, 
                owner_id, category, description, is_public, create_time, last_modify_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """;
        
        String fileId = file.getFileId() != null ? file.getFileId() : IdGenerator.generateId();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            stmt.setString(2, file.getFileName());
            stmt.setString(3, file.getFileType());
            stmt.setLong(4, file.getFileSize());
            stmt.setString(5, file.getFilePath());
            stmt.setString(6, file.getOwnerId());
            
            if (file.getCategory() != null) {
                stmt.setString(7, file.getCategory().name());
            } else {
                stmt.setNull(7, Types.VARCHAR);
            }
            
            stmt.setString(8, file.getDescription());
            stmt.setInt(9, file.isPublic() ? 1 : 0);
            
            int affectedRows = stmt.executeUpdate();
            
            if (affectedRows == 0) {
                throw new SQLException("创建文件元数据失败，没有行被插入");
            }
            
            file.setFileId(fileId);
            logger.info("文件元数据创建成功: " + file.getFileName());
            return file;
            
        } catch (SQLException e) {
            logger.error("创建文件元数据失败", e);
            throw e;
        }
    }

    public Optional<FileMetadata> findById(String fileId) throws SQLException {
        String sql = "SELECT * FROM files WHERE file_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToFileMetadata(rs));
                }
            }
            return Optional.empty();
        }
    }

    public List<FileMetadata> findByOwnerId(String ownerId) throws SQLException {
        String sql = "SELECT * FROM files WHERE owner_id = ? ORDER BY last_modify_time DESC";
        List<FileMetadata> files = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, ownerId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    files.add(mapResultSetToFileMetadata(rs));
                }
            }
        }
        return files;
    }

    public List<FileMetadata> findAll() throws SQLException {
        String sql = "SELECT * FROM files ORDER BY last_modify_time DESC";
        List<FileMetadata> files = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            
            while (rs.next()) {
                files.add(mapResultSetToFileMetadata(rs));
            }
        }
        return files;
    }

    public List<FileMetadata> searchByName(String keyword) throws SQLException {
        String sql = """
            SELECT * FROM files 
            WHERE file_name LIKE ? OR description LIKE ?
            ORDER BY last_modify_time DESC
            """;
        List<FileMetadata> files = new ArrayList<>();
        String likePattern = "%" + keyword + "%";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, likePattern);
            stmt.setString(2, likePattern);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    files.add(mapResultSetToFileMetadata(rs));
                }
            }
        }
        return files;
    }

    public List<FileMetadata> findByCategory(FileCategory category) throws SQLException {
        String sql = "SELECT * FROM files WHERE category = ? ORDER BY last_modify_time DESC";
        List<FileMetadata> files = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, category.name());
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    files.add(mapResultSetToFileMetadata(rs));
                }
            }
        }
        return files;
    }

    public boolean update(FileMetadata file) throws SQLException {
        String sql = """
            UPDATE files SET 
                file_name = ?, 
                file_type = ?, 
                file_size = ?, 
                file_path = ?, 
                category = ?, 
                description = ?, 
                is_public = ?, 
                last_modify_time = CURRENT_TIMESTAMP
            WHERE file_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, file.getFileName());
            stmt.setString(2, file.getFileType());
            stmt.setLong(3, file.getFileSize());
            stmt.setString(4, file.getFilePath());
            
            if (file.getCategory() != null) {
                stmt.setString(5, file.getCategory().name());
            } else {
                stmt.setNull(5, Types.VARCHAR);
            }
            
            stmt.setString(6, file.getDescription());
            stmt.setInt(7, file.isPublic() ? 1 : 0);
            stmt.setString(8, file.getFileId());
            
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean delete(String fileId) throws SQLException {
        String sql = "DELETE FROM files WHERE file_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public long getTotalSizeByOwner(String ownerId) throws SQLException {
        String sql = "SELECT COALESCE(SUM(file_size), 0) FROM files WHERE owner_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, ownerId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getLong(1);
                }
            }
            return 0;
        }
    }

    private FileMetadata mapResultSetToFileMetadata(ResultSet rs) throws SQLException {
        FileMetadata file = new FileMetadata();
        file.setFileId(rs.getString("file_id"));
        file.setFileName(rs.getString("file_name"));
        file.setFileType(rs.getString("file_type"));
        file.setFileSize(rs.getLong("file_size"));
        file.setFilePath(rs.getString("file_path"));
        file.setOwnerId(rs.getString("owner_id"));
        file.setDescription(rs.getString("description"));
        file.setPublic(rs.getInt("is_public") == 1);
        
        String categoryStr = rs.getString("category");
        if (categoryStr != null) {
            file.setCategory(FileCategory.valueOf(categoryStr));
        }
        
        Timestamp createTime = rs.getTimestamp("create_time");
        if (createTime != null) {
            file.setCreateTime(createTime.toLocalDateTime());
        }
        
        Timestamp lastModifyTime = rs.getTimestamp("last_modify_time");
        if (lastModifyTime != null) {
            file.setLastModifyTime(lastModifyTime.toLocalDateTime());
        }
        
        return file;
    }
}
