package com.distributed.server.service;

import com.distributed.common.model.*;
import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.network.UdpTransferService;
import com.distributed.server.network.UdpTransferSession;
import com.distributed.server.util.QRCodeGenerator;
import com.google.zxing.WriterException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class RelayTransferService {
    private static final Logger logger = LogManager.getLogger(RelayTransferService.class);
    
    private final NettyServerConfig config;
    private final UdpTransferService udpTransferService;
    private final FileService fileService;
    private final AuthService authService;
    
    private final Map<String, RelayToken> activeTokens = new ConcurrentHashMap<>();
    private final Map<String, String> tokenToSession = new ConcurrentHashMap<>();
    private final ScheduledExecutorService cleanupScheduler = Executors.newScheduledThreadPool(1);
    
    private static final long TOKEN_EXPIRE_MINUTES = 15;
    private static final long CLEANUP_INTERVAL_MINUTES = 5;

    public RelayTransferService(NettyServerConfig config, 
                                UdpTransferService udpTransferService,
                                FileService fileService,
                                AuthService authService) {
        this.config = config;
        this.udpTransferService = udpTransferService;
        this.fileService = fileService;
        this.authService = authService;
        startCleanupTask();
    }

    private void startCleanupTask() {
        cleanupScheduler.scheduleAtFixedRate(
            this::cleanupExpiredTokens,
            CLEANUP_INTERVAL_MINUTES,
            CLEANUP_INTERVAL_MINUTES,
            TimeUnit.MINUTES
        );
        logger.info("接力令牌清理任务已启动，间隔: " + CLEANUP_INTERVAL_MINUTES + " 分钟");
    }

    private void cleanupExpiredTokens() {
        int cleaned = 0;
        for (Map.Entry<String, RelayToken> entry : activeTokens.entrySet()) {
            if (entry.getValue().isExpired() || 
                entry.getValue().getStatus() == RelayToken.RelayStatus.EXPIRED) {
                activeTokens.remove(entry.getKey());
                tokenToSession.remove(entry.getKey());
                cleaned++;
            }
        }
        if (cleaned > 0) {
            logger.info("清理过期接力令牌: 已清理 " + cleaned + " 个");
        }
    }

    public RelayToken createRelayToken(String userId, String sessionId, 
                                        TransferType transferType,
                                        String sourceDevice, String sourceDeviceType) {
        UdpTransferSession session = udpTransferService.getSession(sessionId);
        if (session == null) {
            throw new RuntimeException("传输会话不存在: " + sessionId);
        }
        
        if (session.getStatus() == TransferStatus.COMPLETED || 
            session.getStatus() == TransferStatus.CANCELLED) {
            throw new RuntimeException("传输会话已结束，无法创建接力令牌");
        }
        
        String tokenId = QRCodeGenerator.generateTokenId();
        String verificationCode = QRCodeGenerator.generateVerificationCode();
        
        RelayToken token = new RelayToken();
        token.setTokenId(tokenId);
        token.setUserId(userId);
        token.setSessionId(sessionId);
        token.setFileId(session.getFileId());
        token.setFileName(session.getFileName());
        token.setFileSize(session.getTotalSize());
        token.setTransferredSize(session.getTransferredSize());
        token.setTransferType(transferType);
        token.setSourceDevice(sourceDevice);
        token.setSourceDeviceType(sourceDeviceType);
        
        try {
            token.setServerHost(InetAddress.getLocalHost().getHostAddress());
        } catch (UnknownHostException e) {
            token.setServerHost("localhost");
        }
        token.setServerTcpPort(config.getTcpPort());
        token.setServerUdpPort(config.getUdpPort());
        
        token.setVerificationCode(verificationCode);
        token.setCreateTime(System.currentTimeMillis());
        token.setExpireTime(System.currentTimeMillis() + TOKEN_EXPIRE_MINUTES * 60 * 1000);
        token.setStatus(RelayToken.RelayStatus.CREATED);
        
        activeTokens.put(tokenId, token);
        tokenToSession.put(tokenId, sessionId);
        
        logger.info("接力令牌已创建: tokenId=" + tokenId + 
            ", sessionId=" + sessionId + 
            ", type=" + transferType +
            ", fileName=" + session.getFileName());
        
        return token;
    }

    public RelayToken getToken(String tokenId) {
        return activeTokens.get(tokenId);
    }

    public String getQRCodeBase64(String tokenId) throws IOException, WriterException {
        RelayToken token = getToken(tokenId);
        if (token == null) {
            throw new RuntimeException("令牌不存在: " + tokenId);
        }
        
        if (!token.isValid()) {
            throw new RuntimeException("令牌已过期或无效");
        }
        
        return QRCodeGenerator.generateRelayQRBase64(token);
    }

    public RelayToken.RelayStatus getTokenStatus(String tokenId) {
        RelayToken token = getToken(tokenId);
        if (token == null) {
            return null;
        }
        return token.getStatus();
    }

    public boolean claimToken(String tokenId, String verificationCode, 
                              String targetDevice, String targetDeviceType,
                              String claimingUserId) throws SQLException {
        RelayToken token = getToken(tokenId);
        if (token == null) {
            throw new RuntimeException("令牌不存在: " + tokenId);
        }
        
        if (!token.isValid()) {
            throw new RuntimeException("令牌已过期或无效");
        }
        
        if (!token.getVerificationCode().equals(verificationCode)) {
            throw new RuntimeException("验证码错误");
        }
        
        if (!token.getUserId().equals(claimingUserId)) {
            Optional<User> userOpt = authService.getUserById(claimingUserId);
            if (userOpt.isEmpty()) {
                throw new RuntimeException("认领用户不存在");
            }
            User claimingUser = userOpt.get();
            if (!claimingUser.isAdmin()) {
                throw new RuntimeException("只有文件所有者或管理员可以认领接力");
            }
        }
        
        token.setTargetDevice(targetDevice);
        token.setTargetDeviceType(targetDeviceType);
        token.setClaimedTime(System.currentTimeMillis());
        token.setStatus(RelayToken.RelayStatus.CLAIMED);
        
        logger.info("接力令牌已认领: tokenId=" + tokenId + 
            ", from=" + token.getSourceDeviceType() + 
            ", to=" + targetDeviceType);
        
        return true;
    }

    public UdpTransferSession resumeTransfer(String tokenId) {
        RelayToken token = getToken(tokenId);
        if (token == null) {
            throw new RuntimeException("令牌不存在: " + tokenId);
        }
        
        if (token.getStatus() != RelayToken.RelayStatus.CLAIMED) {
            throw new RuntimeException("令牌尚未认领，无法继续传输");
        }
        
        String sessionId = tokenToSession.get(tokenId);
        if (sessionId == null) {
            throw new RuntimeException("令牌对应的会话不存在");
        }
        
        UdpTransferSession session = udpTransferService.getSession(sessionId);
        if (session == null) {
            throw new RuntimeException("传输会话已过期，请重新创建接力令牌");
        }
        
        token.setStatus(RelayToken.RelayStatus.TRANSFERRING);
        
        logger.info("接力传输已恢复: tokenId=" + tokenId + 
            ", sessionId=" + sessionId +
            ", resumeOffset=" + session.getTransferredSize());
        
        return session;
    }

    public boolean completeToken(String tokenId) {
        RelayToken token = getToken(tokenId);
        if (token == null) {
            return false;
        }
        
        token.setStatus(RelayToken.RelayStatus.COMPLETED);
        activeTokens.remove(tokenId);
        tokenToSession.remove(tokenId);
        
        logger.info("接力令牌已完成: tokenId=" + tokenId);
        return true;
    }

    public boolean cancelToken(String tokenId, String userId) throws SQLException {
        RelayToken token = getToken(tokenId);
        if (token == null) {
            return false;
        }
        
        if (!token.getUserId().equals(userId)) {
            Optional<User> userOpt = authService.getUserById(userId);
            if (userOpt.isEmpty() || !userOpt.get().isAdmin()) {
                throw new RuntimeException("只有文件所有者或管理员可以取消接力");
            }
        }
        
        token.setStatus(RelayToken.RelayStatus.CANCELLED);
        activeTokens.remove(tokenId);
        tokenToSession.remove(tokenId);
        
        logger.info("接力令牌已取消: tokenId=" + tokenId);
        return true;
    }

    public int getActiveTokenCount() {
        return activeTokens.size();
    }

    public void shutdown() {
        cleanupScheduler.shutdown();
        try {
            if (!cleanupScheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                cleanupScheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            cleanupScheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        
        activeTokens.clear();
        tokenToSession.clear();
        
        logger.info("接力传输服务已关闭");
    }

    public static class RelayInfo {
        private String tokenId;
        private String fileName;
        private long fileSize;
        private long transferredSize;
        private TransferType transferType;
        private RelayToken.RelayStatus status;
        private String sourceDeviceType;
        private String targetDeviceType;
        private long createTime;
        private long expireTime;
        private String verificationCode;
        private String qrCodeBase64;

        public String getTokenId() { return tokenId; }
        public void setTokenId(String tokenId) { this.tokenId = tokenId; }
        public String getFileName() { return fileName; }
        public void setFileName(String fileName) { this.fileName = fileName; }
        public long getFileSize() { return fileSize; }
        public void setFileSize(long fileSize) { this.fileSize = fileSize; }
        public long getTransferredSize() { return transferredSize; }
        public void setTransferredSize(long transferredSize) { this.transferredSize = transferredSize; }
        public TransferType getTransferType() { return transferType; }
        public void setTransferType(TransferType transferType) { this.transferType = transferType; }
        public RelayToken.RelayStatus getStatus() { return status; }
        public void setStatus(RelayToken.RelayStatus status) { this.status = status; }
        public String getSourceDeviceType() { return sourceDeviceType; }
        public void setSourceDeviceType(String sourceDeviceType) { this.sourceDeviceType = sourceDeviceType; }
        public String getTargetDeviceType() { return targetDeviceType; }
        public void setTargetDeviceType(String targetDeviceType) { this.targetDeviceType = targetDeviceType; }
        public long getCreateTime() { return createTime; }
        public void setCreateTime(long createTime) { this.createTime = createTime; }
        public long getExpireTime() { return expireTime; }
        public void setExpireTime(long expireTime) { this.expireTime = expireTime; }
        public String getVerificationCode() { return verificationCode; }
        public void setVerificationCode(String verificationCode) { this.verificationCode = verificationCode; }
        public String getQrCodeBase64() { return qrCodeBase64; }
        public void setQrCodeBase64(String qrCodeBase64) { this.qrCodeBase64 = qrCodeBase64; }
    }

    public RelayInfo getTokenInfo(String tokenId) throws IOException, WriterException {
        RelayToken token = getToken(tokenId);
        if (token == null) {
            return null;
        }
        
        RelayInfo info = new RelayInfo();
        info.setTokenId(token.getTokenId());
        info.setFileName(token.getFileName());
        info.setFileSize(token.getFileSize());
        info.setTransferredSize(token.getTransferredSize());
        info.setTransferType(token.getTransferType());
        info.setStatus(token.getStatus());
        info.setSourceDeviceType(token.getSourceDeviceType());
        info.setTargetDeviceType(token.getTargetDeviceType());
        info.setCreateTime(token.getCreateTime());
        info.setExpireTime(token.getExpireTime());
        
        if (token.getStatus() == RelayToken.RelayStatus.CREATED) {
            info.setVerificationCode(token.getVerificationCode());
            info.setQrCodeBase64(QRCodeGenerator.generateRelayQRBase64(token));
        }
        
        return info;
    }
}
