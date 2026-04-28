package com.distributed.server.network;

import com.distributed.common.model.*;
import com.distributed.common.protocol.UdpDataPacket;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.service.FileService;
import com.distributed.server.storage.FileStorageService;
import com.distributed.server.storage.FileStorageService.FileBlock;
import com.distributed.server.storage.FileStorageService.FileTransferProgress;
import com.distributed.server.storage.dao.TransferSessionDao;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.DatagramChannel;
import io.netty.channel.socket.nio.NioDatagramChannel;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class UdpTransferService {
    private static final Logger logger = LogManager.getLogger(UdpTransferService.class);
    
    private final NettyServerConfig config;
    private final FileService fileService;
    private final TransferSessionDao transferSessionDao;
    private final FileStorageService fileStorageService;
    
    private EventLoopGroup group;
    private DatagramChannel channel;
    private boolean running = false;
    
    private final Map<String, UdpTransferSession> activeSessions = new ConcurrentHashMap<>();
    private final Map<String, InetSocketAddress> sessionAddresses = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, Long>> blockSendTimes = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> sessionLocks = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    
    private final String fileStorageDir;
    
    private static final int MAX_RETRIES = 5;
    private static final long RETRY_BASE_DELAY_MS = 500;
    private static final int MAX_CONSECUTIVE_TIMEOUTS = 3;

    public UdpTransferService(NettyServerConfig config, FileService fileService, 
                               TransferSessionDao transferSessionDao, 
                               FileStorageService fileStorageService) {
        this.config = config;
        this.fileService = fileService;
        this.transferSessionDao = transferSessionDao;
        this.fileStorageService = fileStorageService;
        this.fileStorageDir = config.getFileStorageDirectory();
        
        createStorageDirectory();
    }

    private void createStorageDirectory() {
        Path path = Paths.get(fileStorageDir);
        if (!Files.exists(path)) {
            try {
                Files.createDirectories(path);
            } catch (IOException e) {
                logger.error("创建文件存储目录失败", e);
            }
        }
    }

    public void start() throws InterruptedException {
        if (running) {
            return;
        }
        
        group = new NioEventLoopGroup(config.getUdpThreads());
        
        try {
            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(group)
                .channel(NioDatagramChannel.class)
                .option(ChannelOption.SO_BROADCAST, false)
                .option(ChannelOption.SO_REUSEADDR, true)
                .option(ChannelOption.SO_RCVBUF, 2 * 1024 * 1024)
                .option(ChannelOption.SO_SNDBUF, 2 * 1024 * 1024)
                .handler(new ChannelInboundHandlerAdapter() {
                    @Override
                    public void channelRead(ChannelHandlerContext ctx, Object msg) {
                        if (msg instanceof io.netty.channel.socket.DatagramPacket) {
                            io.netty.channel.socket.DatagramPacket packet = 
                                (io.netty.channel.socket.DatagramPacket) msg;
                            handlePacket(packet);
                        }
                    }
                });
            
            ChannelFuture future = bootstrap.bind(config.getUdpPort()).sync();
            channel = (DatagramChannel) future.channel();
            running = true;
            
            scheduler.scheduleAtFixedRate(this::checkTimeoutSessions, 
                config.getUdpTimeout(), config.getUdpTimeout(), TimeUnit.MILLISECONDS);
            
            logger.info("UDP传输服务已启动，监听端口: " + config.getUdpPort());
            
        } catch (InterruptedException e) {
            logger.error("启动UDP服务失败", e);
            stop();
            throw e;
        }
    }

    public void stop() {
        running = false;
        scheduler.shutdown();
        
        if (channel != null) {
            channel.close();
        }
        
        if (group != null) {
            group.shutdownGracefully();
        }
        
        for (UdpTransferSession session : activeSessions.values()) {
            try {
                saveSession(session);
                closeSession(session);
            } catch (Exception e) {
                logger.error("关闭会话失败", e);
            }
        }
        
        activeSessions.clear();
        sessionAddresses.clear();
        blockSendTimes.clear();
        sessionLocks.clear();
        
        logger.info("UDP传输服务已停止");
    }

    private void handlePacket(io.netty.channel.socket.DatagramPacket datagramPacket) {
        try {
            ByteBuf content = datagramPacket.content();
            byte[] data = new byte[content.readableBytes()];
            content.readBytes(data);
            
            UdpDataPacket packet = UdpDataPacket.fromByteArray(data);
            if (packet == null) {
                return;
            }
            
            packet.setSender(datagramPacket.sender());
            packet.setRecipient(datagramPacket.recipient());
            
            if (packet.isAck()) {
                handleAck(packet);
            } else if (packet.isNack()) {
                handleNack(packet);
            } else {
                handleDataPacket(packet);
            }
            
        } catch (Exception e) {
            logger.error("处理UDP数据包失败", e);
        }
    }

    private void handleDataPacket(UdpDataPacket packet) throws Exception {
        String sessionId = packet.getSessionId();
        if (sessionId == null) {
            return;
        }
        
        UdpTransferSession session = activeSessions.get(sessionId);
        if (session == null) {
            session = loadSessionFromDb(sessionId);
            if (session == null) {
                sendNack(packet.getSender(), sessionId, packet.getBlockNumber());
                return;
            }
            activeSessions.put(sessionId, session);
            sessionLocks.put(sessionId, new ReentrantLock());
        }
        
        if (!sessionAddresses.containsKey(sessionId)) {
            sessionAddresses.put(sessionId, packet.getSender());
        }
        
        if (session.getTransferType() == TransferType.UPLOAD) {
            handleUploadData(session, packet);
        } else {
            handleDownloadData(session, packet);
        }
    }

    private void handleUploadData(UdpTransferSession session, UdpDataPacket packet) throws Exception {
        if (!packet.validateChecksum()) {
            logger.warn("数据包校验失败: session=" + session.getSessionId() + ", block=" + packet.getBlockNumber());
            sendNack(packet.getSender(), session.getSessionId(), packet.getBlockNumber());
            session.incrementChecksumErrors();
            return;
        }
        
        int blockNumber = packet.getBlockNumber();
        
        if (session.isBlockReceived(blockNumber)) {
            sendAck(packet.getSender(), session.getSessionId(), blockNumber);
            return;
        }
        
        ReentrantLock lock = sessionLocks.computeIfAbsent(session.getSessionId(), k -> new ReentrantLock());
        lock.lock();
        try {
            int blockSize = session.getBlockSize();
            long offset = (long) blockNumber * blockSize;
            
            fileStorageService.writeBlock(session.getTempFilePath(), offset, packet.getData());
            
            session.markBlockReceived(blockNumber);
            session.resetConsecutiveTimeouts();
            
            if (session.isTransferComplete()) {
                completeUpload(session);
            }
            
        } finally {
            lock.unlock();
        }
        
        sendAck(packet.getSender(), session.getSessionId(), blockNumber);
        
        int progress = session.getProgress();
        if (progress % 10 == 0 || packet.isLast()) {
            transferSessionDao.updateProgress(session.getSessionId(), 
                session.getTransferredSize(), session.getReceivedBlocks());
        }
    }

    private void completeUpload(UdpTransferSession session) throws Exception {
        String tempFilePath = session.getTempFilePath();
        
        fileStorageService.verifyFileIntegrity(tempFilePath, session.getTotalSize());
        
        FileMetadata metadata = fileService.uploadFile(
            session.getFileName(), session.getTotalSize(), session.getUserId()
        );
        
        File tempFile = new File(tempFilePath);
        File destFile = new File(metadata.getFilePath());
        if (destFile.exists()) {
            destFile.delete();
        }
        
        if (!tempFile.renameTo(destFile)) {
            Files.copy(tempFile.toPath(), destFile.toPath());
            tempFile.delete();
        }
        
        session.setFileId(metadata.getFileId());
        session.setStatus(TransferStatus.COMPLETED);
        
        transferSessionDao.completeSession(session.getSessionId());
        
        activeSessions.remove(session.getSessionId());
        sessionAddresses.remove(session.getSessionId());
        blockSendTimes.remove(session.getSessionId());
        sessionLocks.remove(session.getSessionId());
        
        logger.info("上传完成: sessionId=" + session.getSessionId() + 
            ", fileName=" + session.getFileName() + 
            ", size=" + session.getTotalSize());
    }

    private void handleDownloadData(UdpTransferSession session, UdpDataPacket packet) {
        if (packet.isAck()) {
            handleAck(packet);
        }
    }

    private void handleAck(UdpDataPacket packet) {
        String sessionId = packet.getSessionId();
        UdpTransferSession session = activeSessions.get(sessionId);
        
        if (session == null) {
            return;
        }
        
        int blockNumber = packet.getBlockNumber();
        session.markBlockAcked(blockNumber);
        
        Map<Integer, Long> sendTimes = blockSendTimes.get(sessionId);
        if (sendTimes != null) {
            sendTimes.remove(blockNumber);
        }
        
        session.resetConsecutiveTimeouts();
        
        synchronized (session) {
            session.notify();
        }
        
        if (session.getTransferType() == TransferType.DOWNLOAD) {
            if (session.isTransferComplete()) {
                completeDownload(session);
            }
        }
    }

    private void handleNack(UdpDataPacket packet) {
        String sessionId = packet.getSessionId();
        UdpTransferSession session = activeSessions.get(sessionId);
        
        if (session == null) {
            return;
        }
        
        int blockNumber = packet.getBlockNumber();
        session.markBlockForRetransmission(blockNumber);
        session.incrementNackCount();
        
        if (session.getTransferType() == TransferType.DOWNLOAD) {
            logger.debug("收到NACK，重传数据块: session=" + sessionId + ", block=" + blockNumber);
            resendBlock(session, blockNumber);
        }
    }

    private void completeDownload(UdpTransferSession session) {
        session.setStatus(TransferStatus.COMPLETED);
        try {
            transferSessionDao.completeSession(session.getSessionId());
        } catch (Exception e) {
            logger.error("更新会话状态失败: session=" + session.getSessionId(), e);
        }
        
        activeSessions.remove(session.getSessionId());
        sessionAddresses.remove(session.getSessionId());
        blockSendTimes.remove(session.getSessionId());
        sessionLocks.remove(session.getSessionId());
        
        logger.info("下载完成: sessionId=" + session.getSessionId() + 
            ", fileName=" + session.getFileName());
    }

    private void resendBlock(UdpTransferSession session, int blockNumber) {
        try {
            String sourceFilePath = session.getSourceFilePath();
            int blockSize = session.getBlockSize();
            
            FileBlock fileBlock = fileStorageService.readFileBlock(sourceFilePath, blockNumber, blockSize);
            
            UdpDataPacket packet = new UdpDataPacket(
                session.getSessionId(),
                blockNumber,
                session.getTotalBlocks(),
                (long) blockNumber * blockSize,
                fileBlock.getData()
            );
            
            InetSocketAddress clientAddress = sessionAddresses.get(session.getSessionId());
            if (clientAddress != null) {
                sendPacket(packet, clientAddress);
                recordBlockSendTime(session.getSessionId(), blockNumber);
                session.incrementRetransmissionCount();
            }
            
        } catch (Exception e) {
            logger.error("重发数据块失败: session=" + session.getSessionId() + ", block=" + blockNumber, e);
        }
    }

    private void sendAck(InetSocketAddress recipient, String sessionId, int blockNumber) {
        UdpDataPacket ackPacket = UdpDataPacket.createAck(sessionId, blockNumber);
        sendPacket(ackPacket, recipient);
    }

    private void sendNack(InetSocketAddress recipient, String sessionId, int blockNumber) {
        UdpDataPacket nackPacket = UdpDataPacket.createNack(sessionId, blockNumber);
        sendPacket(nackPacket, recipient);
    }

    private void sendPacket(UdpDataPacket packet, InetSocketAddress recipient) {
        if (channel == null || !channel.isActive()) {
            return;
        }
        
        byte[] data = packet.toByteArray();
        ByteBuf buffer = channel.alloc().buffer(data.length);
        buffer.writeBytes(data);
        
        io.netty.channel.socket.DatagramPacket datagramPacket = 
            new io.netty.channel.socket.DatagramPacket(buffer, recipient);
        
        channel.writeAndFlush(datagramPacket);
    }

    private void recordBlockSendTime(String sessionId, int blockNumber) {
        Map<Integer, Long> sendTimes = blockSendTimes.computeIfAbsent(sessionId, k -> new ConcurrentHashMap<>());
        sendTimes.put(blockNumber, System.currentTimeMillis());
    }

    private void checkTimeouts(UdpTransferSession session) {
        String sessionId = session.getSessionId();
        Map<Integer, Long> sendTimes = blockSendTimes.get(sessionId);
        
        if (sendTimes == null || sendTimes.isEmpty()) {
            return;
        }
        
        long now = System.currentTimeMillis();
        long timeout = config.getUdpTimeout();
        
        for (Map.Entry<Integer, Long> entry : new HashMap<>(sendTimes).entrySet()) {
            int blockNumber = entry.getKey();
            long sendTime = entry.getValue();
            
            if (now - sendTime > timeout) {
                if (session.canRetry(blockNumber)) {
                    logger.warn("数据块超时，重传: session=" + sessionId + ", block=" + blockNumber + 
                        ", attempt=" + session.getRetryCount(blockNumber));
                    resendBlock(session, blockNumber);
                } else {
                    session.incrementConsecutiveTimeouts();
                    logger.error("数据块重传次数超限: session=" + sessionId + ", block=" + blockNumber);
                    
                    if (session.getConsecutiveTimeouts() >= MAX_CONSECUTIVE_TIMEOUTS) {
                        session.setStatus(TransferStatus.FAILED);
                        logger.error("传输失败，连续超时次数过多: session=" + sessionId);
                    }
                }
            }
        }
    }

    private void checkTimeoutSessions() {
        for (UdpTransferSession session : activeSessions.values()) {
            if (session.getStatus() == TransferStatus.TRANSFERRING) {
                checkTimeouts(session);
            }
        }
    }

    private UdpTransferSession loadSessionFromDb(String sessionId) {
        try {
            Optional<TransferSessionDao.TransferSession> dbSession = 
                transferSessionDao.findById(sessionId);
            
            if (dbSession.isPresent()) {
                TransferSessionDao.TransferSession db = dbSession.get();
                UdpTransferSession session = new UdpTransferSession();
                session.setSessionId(db.getSessionId());
                session.setFileId(db.getFileId());
                session.setFileName(db.getFileName());
                session.setUserId(db.getUserId());
                session.setTotalSize(db.getTotalSize());
                session.setTransferredSize(db.getTransferredSize());
                session.setTransferType(db.getTransferType());
                session.setStatus(db.getStatus());
                session.setBlockSize(db.getBlockSize());
                session.setTotalBlocks(db.getTotalBlocks());
                session.setReceivedBlocks(db.getReceivedBlocks());
                
                if (db.getTransferType() == TransferType.UPLOAD) {
                    String userDir = fileStorageDir + File.separator + db.getUserId();
                    String tempFileName = db.getSessionId() + "_" + db.getFileName();
                    session.setTempFilePath(userDir + File.separator + tempFileName);
                } else {
                    session.setSourceFilePath(db.getSourceFilePath());
                }
                
                return session;
            }
        } catch (Exception e) {
            logger.error("从数据库加载会话失败", e);
        }
        return null;
    }

    private void saveSession(UdpTransferSession session) throws Exception {
        transferSessionDao.updateProgress(
            session.getSessionId(),
            session.getTransferredSize(),
            session.getReceivedBlocks()
        );
        transferSessionDao.updateStatus(session.getSessionId(), session.getStatus());
    }

    private void closeSession(UdpTransferSession session) throws Exception {
    }

    public UdpTransferSession createUploadSession(String fileName, long fileSize, 
                                                   String userId, long resumeOffset) throws Exception {
        String sessionId = IdGenerator.generateId();
        
        String userDir = fileStorageDir + File.separator + userId;
        new File(userDir).mkdirs();
        
        String tempFileName = sessionId + "_" + fileName;
        String tempFilePath = userDir + File.separator + tempFileName;
        
        int totalBlocks = (int) Math.ceil((double) fileSize / config.getBlockSize());
        
        UdpTransferSession session = new UdpTransferSession();
        session.setSessionId(sessionId);
        session.setFileName(fileName);
        session.setUserId(userId);
        session.setTotalSize(fileSize);
        session.setTransferType(TransferType.UPLOAD);
        session.setStatus(TransferStatus.TRANSFERRING);
        session.setBlockSize(config.getBlockSize());
        session.setTotalBlocks(totalBlocks);
        session.setTempFilePath(tempFilePath);
        session.setTransferredSize(resumeOffset);
        session.setMaxRetries(MAX_RETRIES);
        
        if (resumeOffset > 0) {
            int startBlock = (int) (resumeOffset / config.getBlockSize());
            for (int i = 0; i < startBlock; i++) {
                session.markBlockReceived(i);
            }
        }
        
        transferSessionDao.createSessionFromUdpSession(session);
        activeSessions.put(sessionId, session);
        sessionLocks.put(sessionId, new ReentrantLock());
        
        logger.info("上传会话创建: sessionId=" + sessionId + 
            ", fileName=" + fileName + 
            ", totalBlocks=" + totalBlocks +
            ", resumeOffset=" + resumeOffset);
        
        return session;
    }

    public UdpTransferSession createDownloadSession(String fileId, String userId, 
                                                     long resumeOffset) throws Exception {
        FileMetadata metadata = fileService.getFileMetadata(fileId);
        if (metadata == null) {
            throw new Exception("文件不存在");
        }
        
        if (!fileService.canRead(fileId, userId)) {
            throw new Exception("没有权限下载此文件");
        }
        
        String sessionId = IdGenerator.generateId();
        long fileSize = metadata.getFileSize();
        int totalBlocks = (int) Math.ceil((double) fileSize / config.getBlockSize());
        
        UdpTransferSession session = new UdpTransferSession();
        session.setSessionId(sessionId);
        session.setFileId(fileId);
        session.setFileName(metadata.getFileName());
        session.setUserId(userId);
        session.setTotalSize(fileSize);
        session.setTransferType(TransferType.DOWNLOAD);
        session.setStatus(TransferStatus.TRANSFERRING);
        session.setBlockSize(config.getBlockSize());
        session.setTotalBlocks(totalBlocks);
        session.setSourceFilePath(metadata.getFilePath());
        session.setTransferredSize(resumeOffset);
        session.setMaxRetries(MAX_RETRIES);
        
        transferSessionDao.createSessionFromUdpSession(session);
        activeSessions.put(sessionId, session);
        sessionLocks.put(sessionId, new ReentrantLock());
        
        logger.info("下载会话创建: sessionId=" + sessionId + 
            ", fileId=" + fileId + 
            ", totalBlocks=" + totalBlocks +
            ", resumeOffset=" + resumeOffset);
        
        return session;
    }

    public void startDownload(String sessionId, InetSocketAddress clientAddress) {
        UdpTransferSession session = activeSessions.get(sessionId);
        if (session == null) {
            return;
        }
        
        sessionAddresses.put(sessionId, clientAddress);
        
        new Thread(() -> {
            try {
                sendDownloadData(session);
            } catch (Exception e) {
                logger.error("发送下载数据失败", e);
                session.setStatus(TransferStatus.FAILED);
            }
        }, "UDP-Download-" + sessionId).start();
    }

    private void sendDownloadData(UdpTransferSession session) throws Exception {
        String sourceFilePath = session.getSourceFilePath();
        int windowSize = config.getWindowSize();
        int blockSize = session.getBlockSize();
        int totalBlocks = session.getTotalBlocks();
        
        int startBlock = (int) (session.getTransferredSize() / blockSize);
        
        for (int blockNumber = startBlock; blockNumber < totalBlocks; ) {
            if (session.getStatus() != TransferStatus.TRANSFERRING) {
                logger.warn("传输已暂停或取消: session=" + session.getSessionId());
                break;
            }
            
            int pendingCount = session.getPendingBlocksCount();
            
            while (pendingCount < windowSize && blockNumber < totalBlocks) {
                if (session.isBlockAcked(blockNumber)) {
                    blockNumber++;
                    continue;
                }
                
                sendDownloadBlock(session, blockNumber);
                session.addPendingBlock(blockNumber);
                recordBlockSendTime(session.getSessionId(), blockNumber);
                blockNumber++;
                pendingCount++;
            }
            
            synchronized (session) {
                try {
                    session.wait(config.getUdpTimeout());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            
            checkTimeouts(session);
            
            int progress = session.getProgress();
            if (progress % 5 == 0) {
                logger.debug("下载进度: session=" + session.getSessionId() + 
                    ", progress=" + progress + "%" +
                    ", pending=" + session.getPendingBlocksCount() +
                    ", acked=" + session.getAckedBlocksCount());
            }
        }
        
        long waitStart = System.currentTimeMillis();
        while (session.getAckedBlocksCount() < totalBlocks &&
               System.currentTimeMillis() - waitStart < config.getUdpTimeout() * 5) {
            
            synchronized (session) {
                try {
                    session.wait(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            
            checkTimeouts(session);
        }
        
        if (session.getAckedBlocksCount() >= totalBlocks) {
            completeDownload(session);
        } else {
            logger.error("下载超时，部分数据块未确认: session=" + session.getSessionId() +
                ", acked=" + session.getAckedBlocksCount() + 
                ", total=" + totalBlocks);
            session.setStatus(TransferStatus.FAILED);
        }
    }

    private void sendDownloadBlock(UdpTransferSession session, int blockNumber) throws Exception {
        String sourceFilePath = session.getSourceFilePath();
        int blockSize = session.getBlockSize();
        
        FileBlock fileBlock = fileStorageService.readFileBlock(sourceFilePath, blockNumber, blockSize);
        
        UdpDataPacket packet = new UdpDataPacket(
            session.getSessionId(),
            blockNumber,
            session.getTotalBlocks(),
            (long) blockNumber * blockSize,
            fileBlock.getData()
        );
        
        InetSocketAddress clientAddress = sessionAddresses.get(session.getSessionId());
        if (clientAddress != null) {
            sendPacket(packet, clientAddress);
        }
    }

    public boolean isRunning() {
        return running;
    }

    public UdpTransferSession getSession(String sessionId) {
        UdpTransferSession session = activeSessions.get(sessionId);
        if (session == null) {
            session = loadSessionFromDb(sessionId);
        }
        return session;
    }
    
    public TransferStats getTransferStats() {
        TransferStats stats = new TransferStats();
        stats.setActiveSessions(activeSessions.size());
        
        int totalPending = 0;
        int totalAcked = 0;
        int totalRetransmitted = 0;
        
        for (UdpTransferSession session : activeSessions.values()) {
            totalPending += session.getPendingBlocksCount();
            totalAcked += session.getAckedBlocksCount();
            totalRetransmitted += session.getRetransmissionCount();
        }
        
        stats.setTotalPendingBlocks(totalPending);
        stats.setTotalAckedBlocks(totalAcked);
        stats.setTotalRetransmissions(totalRetransmitted);
        
        return stats;
    }
    
    public static class TransferStats {
        private int activeSessions;
        private int totalPendingBlocks;
        private int totalAckedBlocks;
        private int totalRetransmissions;
        
        public int getActiveSessions() { return activeSessions; }
        public void setActiveSessions(int activeSessions) { this.activeSessions = activeSessions; }
        public int getTotalPendingBlocks() { return totalPendingBlocks; }
        public void setTotalPendingBlocks(int totalPendingBlocks) { this.totalPendingBlocks = totalPendingBlocks; }
        public int getTotalAckedBlocks() { return totalAckedBlocks; }
        public void setTotalAckedBlocks(int totalAckedBlocks) { this.totalAckedBlocks = totalAckedBlocks; }
        public int getTotalRetransmissions() { return totalRetransmissions; }
        public void setTotalRetransmissions(int totalRetransmissions) { this.totalRetransmissions = totalRetransmissions; }
    }
}
