package com.distributed.server.storage.dao;

import com.distributed.common.model.ShareLink;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class ShareLinkDao {
    private static final Logger logger = LogManager.getLogger(ShareLinkDao.class);
    private final DataSourceManager dataSourceManager;

    public ShareLinkDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public ShareLink createShareLink(ShareLink shareLink) throws SQLException {
        String sql = """
            INSERT INTO share_links (link_id, file_id, share_code, creator_id, 
                max_downloads, download_count, is_active, create_time, expire_time)
            VALUES (?, ?, ?, ?, ?, 0, 1, CURRENT_TIMESTAMP, ?)
            """;
        
        String linkId = shareLink.getLinkId() != null ? 
            shareLink.getLinkId() : IdGenerator.generateId();
        
        String shareCode = shareLink.getShareCode() != null ? 
            shareLink.getShareCode() : IdGenerator.generateShareCode();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, linkId);
            stmt.setString(2, shareLink.getFileId());
            stmt.setString(3, shareCode);
            stmt.setString(4, shareLink.getCreatorId());
            stmt.setInt(5, shareLink.getMaxDownloads());
            
            if (shareLink.getExpireTime() != null) {
                stmt.setTimestamp(6, Timestamp.valueOf(shareLink.getExpireTime()));
            } else {
                stmt.setNull(6, Types.TIMESTAMP);
            }
            
            stmt.executeUpdate();
            shareLink.setLinkId(linkId);
            shareLink.setShareCode(shareCode);
            shareLink.setDownloadCount(0);
            shareLink.setActive(true);
            
            logger.info("分享链接创建成功: code=" + shareCode + ", fileId=" + shareLink.getFileId());
            return shareLink;
            
        } catch (SQLException e) {
            logger.error("创建分享链接失败", e);
            throw e;
        }
    }

    public Optional<ShareLink> findById(String linkId) throws SQLException {
        String sql = "SELECT * FROM share_links WHERE link_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, linkId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToShareLink(rs));
                }
            }
            return Optional.empty();
        }
    }

    public Optional<ShareLink> findByShareCode(String shareCode) throws SQLException {
        String sql = """
            SELECT * FROM share_links 
            WHERE share_code = ? AND is_active = 1 
            AND (expire_time IS NULL OR expire_time > CURRENT_TIMESTAMP)
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, shareCode.toUpperCase());
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    ShareLink link = mapResultSetToShareLink(rs);
                    if (link.getMaxDownloads() <= 0 || link.getDownloadCount() < link.getMaxDownloads()) {
                        return Optional.of(link);
                    }
                }
            }
            return Optional.empty();
        }
    }

    public List<ShareLink> findByCreatorId(String creatorId) throws SQLException {
        String sql = "SELECT * FROM share_links WHERE creator_id = ? ORDER BY create_time DESC";
        List<ShareLink> links = new ArrayList<>();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, creatorId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    links.add(mapResultSetToShareLink(rs));
                }
            }
        }
        return links;
    }

    public boolean incrementDownloadCount(String linkId) throws SQLException {
        String sql = "UPDATE share_links SET download_count = download_count + 1 WHERE link_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, linkId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean delete(String linkId) throws SQLException {
        String sql = "DELETE FROM share_links WHERE link_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, linkId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean deactivate(String linkId) throws SQLException {
        String sql = "UPDATE share_links SET is_active = 0 WHERE link_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, linkId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    private ShareLink mapResultSetToShareLink(ResultSet rs) throws SQLException {
        ShareLink link = new ShareLink();
        link.setLinkId(rs.getString("link_id"));
        link.setFileId(rs.getString("file_id"));
        link.setShareCode(rs.getString("share_code"));
        link.setCreatorId(rs.getString("creator_id"));
        link.setMaxDownloads(rs.getInt("max_downloads"));
        link.setDownloadCount(rs.getInt("download_count"));
        link.setActive(rs.getInt("is_active") == 1);
        
        Timestamp createTime = rs.getTimestamp("create_time");
        if (createTime != null) {
            link.setCreateTime(createTime.toLocalDateTime());
        }
        
        Timestamp expireTime = rs.getTimestamp("expire_time");
        if (expireTime != null) {
            link.setExpireTime(expireTime.toLocalDateTime());
        }
        
        return link;
    }
}
