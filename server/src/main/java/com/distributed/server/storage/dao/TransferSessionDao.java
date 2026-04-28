package com.distributed.server.storage.dao;

import com.distributed.common.model.TransferStatus;
import com.distributed.common.model.TransferType;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.*;

public class TransferSessionDao {
    private static final Logger logger = LogManager.getLogger(TransferSessionDao.class);
    private final DataSourceManager dataSourceManager;

    public TransferSessionDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public TransferSession createSession(TransferSession session) throws SQLException {
        String sql = """
            INSERT INTO transfer_sessions (session_id, file_id, file_name, user_id, 
                transfer_type, total_size, transferred_size, status, server_address, 
                server_port, block_size, total_blocks, received_blocks, 
                create_time, update_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """;
        
        String sessionId = session.getSessionId() != null ? 
            session.getSessionId() : IdGenerator.generateId();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, sessionId);
            stmt.setString(2, session.getFileId());
            stmt.setString(3, session.getFileName());
            stmt.setString(4, session.getUserId());
            stmt.setString(5, session.getTransferType() != null ? 
                session.getTransferType().name() : null);
            stmt.setLong(6, session.getTotalSize());
            stmt.setLong(7, session.getTransferredSize());
            stmt.setString(8, session.getStatus() != null ? 
                session.getStatus().name() : TransferStatus.PENDING.name());
            stmt.setString(9, session.getServerAddress());
            stmt.setInt(10, session.getServerPort() != null ? session.getServerPort() : 0);
            stmt.setInt(11, session.getBlockSize());
            stmt.setInt(12, session.getTotalBlocks());
            stmt.setString(13, serializeReceivedBlocks(session.getReceivedBlocks()));
            
            stmt.executeUpdate();
            session.setSessionId(sessionId);
            
            logger.info("传输会话创建成功: sessionId=" + sessionId + 
                ", fileName=" + session.getFileName() + 
                ", type=" + session.getTransferType());
            
            return session;
            
        } catch (SQLException e) {
            logger.error("创建传输会话失败", e);
            throw e;
        }
    }

    public TransferSession createSessionFromUdpSession(com.distributed.server.network.UdpTransferSession udpSession) throws SQLException {
        TransferSession session = new TransferSession();
        session.setSessionId(udpSession.getSessionId());
        session.setFileId(udpSession.getFileId());
        session.setFileName(udpSession.getFileName());
        session.setUserId(udpSession.getUserId());
        session.setTransferType(udpSession.getTransferType());
        session.setTotalSize(udpSession.getTotalSize());
        session.setTransferredSize(udpSession.getTransferredSize());
        session.setStatus(udpSession.getStatus());
        session.setBlockSize(udpSession.getBlockSize());
        session.setTotalBlocks(udpSession.getTotalBlocks());
        session.setReceivedBlocks(udpSession.getReceivedBlocks());
        return createSession(session);
    }

    public Optional<TransferSession> findById(String sessionId) throws SQLException {
        String sql = "SELECT * FROM transfer_sessions WHERE session_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, sessionId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToTransferSession(rs));
                }
            }
            return Optional.empty();
        }
    }

    public Optional<TransferSession> findResumableSession(String userId, String fileName, TransferType type) throws SQLException {
        String sql = """
            SELECT * FROM transfer_sessions 
            WHERE user_id = ? AND file_name = ? AND transfer_type = ? 
            AND status IN ('PENDING', 'PAUSED')
            ORDER BY update_time DESC
            LIMIT 1
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, userId);
            stmt.setString(2, fileName);
            stmt.setString(3, type.name());
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(mapResultSetToTransferSession(rs));
                }
            }
            return Optional.empty();
        }
    }

    public boolean updateProgress(String sessionId, long transferredSize, 
                                   Set<Integer> receivedBlocks) throws SQLException {
        String sql = """
            UPDATE transfer_sessions SET 
                transferred_size = ?, 
                received_blocks = ?, 
                status = ?, 
                update_time = CURRENT_TIMESTAMP
            WHERE session_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setLong(1, transferredSize);
            stmt.setString(2, serializeReceivedBlocks(receivedBlocks));
            stmt.setString(3, TransferStatus.TRANSFERRING.name());
            stmt.setString(4, sessionId);
            
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean updateStatus(String sessionId, TransferStatus status) throws SQLException {
        String sql = """
            UPDATE transfer_sessions SET 
                status = ?, 
                update_time = CURRENT_TIMESTAMP
            WHERE session_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, status.name());
            stmt.setString(2, sessionId);
            
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean completeSession(String sessionId) throws SQLException {
        String sql = """
            UPDATE transfer_sessions SET 
                status = 'COMPLETED', 
                transferred_size = total_size, 
                update_time = CURRENT_TIMESTAMP
            WHERE session_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, sessionId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public boolean delete(String sessionId) throws SQLException {
        String sql = "DELETE FROM transfer_sessions WHERE session_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, sessionId);
            int affectedRows = stmt.executeUpdate();
            return affectedRows > 0;
        }
    }

    public void cleanupCompletedSessions(int keepDays) throws SQLException {
        String sql = """
            DELETE FROM transfer_sessions 
            WHERE status IN ('COMPLETED', 'FAILED', 'CANCELLED')
            AND julianday('now') - julianday(update_time) > ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setInt(1, keepDays);
            int deletedCount = stmt.executeUpdate();
            
            if (deletedCount > 0) {
                logger.info("已清理 " + deletedCount + " 条过期的传输会话记录");
            }
        }
    }

    private String serializeReceivedBlocks(Set<Integer> receivedBlocks) {
        if (receivedBlocks == null || receivedBlocks.isEmpty()) {
            return "";
        }
        return String.join(",", receivedBlocks.stream()
            .map(String::valueOf)
            .toArray(String[]::new));
    }

    private Set<Integer> deserializeReceivedBlocks(String str) {
        Set<Integer> blocks = new HashSet<>();
        if (str == null || str.isEmpty()) {
            return blocks;
        }
        for (String s : str.split(",")) {
            try {
                blocks.add(Integer.parseInt(s.trim()));
            } catch (NumberFormatException e) {
            }
        }
        return blocks;
    }

    private TransferSession mapResultSetToTransferSession(ResultSet rs) throws SQLException {
        TransferSession session = new TransferSession();
        session.setSessionId(rs.getString("session_id"));
        session.setFileId(rs.getString("file_id"));
        session.setFileName(rs.getString("file_name"));
        session.setUserId(rs.getString("user_id"));
        
        String typeStr = rs.getString("transfer_type");
        if (typeStr != null) {
            session.setTransferType(TransferType.valueOf(typeStr));
        }
        
        session.setTotalSize(rs.getLong("total_size"));
        session.setTransferredSize(rs.getLong("transferred_size"));
        
        String statusStr = rs.getString("status");
        if (statusStr != null) {
            session.setStatus(TransferStatus.valueOf(statusStr));
        }
        
        session.setServerAddress(rs.getString("server_address"));
        session.setServerPort(rs.getInt("server_port"));
        session.setBlockSize(rs.getInt("block_size"));
        session.setTotalBlocks(rs.getInt("total_blocks"));
        session.setReceivedBlocks(deserializeReceivedBlocks(rs.getString("received_blocks")));
        
        return session;
    }

    public static class TransferSession {
        private String sessionId;
        private String fileId;
        private String fileName;
        private String userId;
        private TransferType transferType;
        private long totalSize;
        private long transferredSize;
        private TransferStatus status;
        private String serverAddress;
        private Integer serverPort;
        private int blockSize;
        private int totalBlocks;
        private Set<Integer> receivedBlocks = new HashSet<>();
        private String sourceFilePath;
        private String tempFilePath;

        public TransferSession() {
            this.blockSize = 65536;
            this.status = TransferStatus.PENDING;
        }

        public String getSessionId() {
            return sessionId;
        }

        public void setSessionId(String sessionId) {
            this.sessionId = sessionId;
        }

        public String getFileId() {
            return fileId;
        }

        public void setFileId(String fileId) {
            this.fileId = fileId;
        }

        public String getFileName() {
            return fileName;
        }

        public void setFileName(String fileName) {
            this.fileName = fileName;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(String userId) {
            this.userId = userId;
        }

        public TransferType getTransferType() {
            return transferType;
        }

        public void setTransferType(TransferType transferType) {
            this.transferType = transferType;
        }

        public long getTotalSize() {
            return totalSize;
        }

        public void setTotalSize(long totalSize) {
            this.totalSize = totalSize;
        }

        public long getTransferredSize() {
            return transferredSize;
        }

        public void setTransferredSize(long transferredSize) {
            this.transferredSize = transferredSize;
        }

        public TransferStatus getStatus() {
            return status;
        }

        public void setStatus(TransferStatus status) {
            this.status = status;
        }

        public String getServerAddress() {
            return serverAddress;
        }

        public void setServerAddress(String serverAddress) {
            this.serverAddress = serverAddress;
        }

        public Integer getServerPort() {
            return serverPort;
        }

        public void setServerPort(Integer serverPort) {
            this.serverPort = serverPort;
        }

        public int getBlockSize() {
            return blockSize;
        }

        public void setBlockSize(int blockSize) {
            this.blockSize = blockSize;
        }

        public int getTotalBlocks() {
            return totalBlocks;
        }

        public void setTotalBlocks(int totalBlocks) {
            this.totalBlocks = totalBlocks;
        }

        public Set<Integer> getReceivedBlocks() {
            return receivedBlocks;
        }

        public void setReceivedBlocks(Set<Integer> receivedBlocks) {
            this.receivedBlocks = receivedBlocks;
        }

        public String getSourceFilePath() {
            return sourceFilePath;
        }

        public void setSourceFilePath(String sourceFilePath) {
            this.sourceFilePath = sourceFilePath;
        }

        public String getTempFilePath() {
            return tempFilePath;
        }

        public void setTempFilePath(String tempFilePath) {
            this.tempFilePath = tempFilePath;
        }

        public int getProgress() {
            if (totalSize <= 0) return 0;
            return (int) ((transferredSize * 100) / totalSize);
        }
    }
}
