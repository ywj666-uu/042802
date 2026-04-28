package com.distributed.client.network;

import com.distributed.client.config.NettyClientConfig;
import com.distributed.common.model.TransferStatus;
import com.distributed.common.model.TransferType;
import com.distributed.common.protocol.UdpDataPacket;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.DatagramPacket;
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
import java.util.concurrent.atomic.AtomicLong;

public class UdpTransferClient {
    private static final Logger logger = LogManager.getLogger(UdpTransferClient.class);
    
    private final NettyClientConfig config;
    private InetSocketAddress serverAddress;
    
    private EventLoopGroup group;
    private Channel channel;
    private boolean running = false;
    
    private final Map<String, TransferSession> activeSessions = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    public UdpTransferClient(NettyClientConfig config) {
        this.config = config;
        createDirectories();
    }

    private void createDirectories() {
        try {
            Path downloadPath = Paths.get(config.getDownloadDirectory());
            Path uploadPath = Paths.get(config.getUploadDirectory());
            Path tempPath = Paths.get(config.getTempDirectory());
            
            Files.createDirectories(downloadPath);
            Files.createDirectories(uploadPath);
            Files.createDirectories(tempPath);
        } catch (IOException e) {
            logger.error("创建目录失败", e);
        }
    }

    public void start(String serverHost, int serverUdpPort) throws InterruptedException {
        if (running) {
            return;
        }
        
        this.serverAddress = new InetSocketAddress(serverHost, serverUdpPort);
        group = new NioEventLoopGroup(config.getWorkerThreads());
        
        try {
            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(group)
                .channel(NioDatagramChannel.class)
                .option(ChannelOption.SO_BROADCAST, false)
                .option(ChannelOption.SO_REUSEADDR, true)
                .option(ChannelOption.SO_RCVBUF, 1024 * 1024)
                .option(ChannelOption.SO_SNDBUF, 1024 * 1024)
                .handler(new ChannelInboundHandlerAdapter() {
                    @Override
                    public void channelRead(ChannelHandlerContext ctx, Object msg) {
                        if (msg instanceof DatagramPacket) {
                            DatagramPacket datagram = (DatagramPacket) msg;
                            handlePacket(datagram);
                        }
                    }
                });
            
            channel = bootstrap.bind(0).sync().channel();
            running = true;
            
            scheduler.scheduleAtFixedRate(this::checkTimeoutSessions, 
                config.getUdpTimeout(), config.getUdpTimeout(), TimeUnit.MILLISECONDS);
            
            logger.info("UDP传输客户端已启动，本地端口: " + 
                ((InetSocketAddress) channel.localAddress()).getPort());
            
        } catch (InterruptedException e) {
            logger.error("启动UDP客户端失败", e);
            stop();
            throw e;
        }
    }

    public void stop() {
        running = false;
        scheduler.shutdown();
        
        for (TransferSession session : activeSessions.values()) {
            try {
                closeSession(session);
            } catch (Exception e) {
                logger.error("关闭会话失败", e);
            }
        }
        activeSessions.clear();
        
        if (channel != null) {
            channel.close();
        }
        
        if (group != null) {
            group.shutdownGracefully();
        }
        
        logger.info("UDP传输客户端已停止");
    }

    private void handlePacket(DatagramPacket datagram) {
        try {
            ByteBuf content = datagram.content();
            byte[] data = new byte[content.readableBytes()];
            content.readBytes(data);
            
            UdpDataPacket packet = UdpDataPacket.fromByteArray(data);
            if (packet == null) {
                return;
            }
            
            packet.setSender(datagram.sender());
            packet.setRecipient(datagram.recipient());
            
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

    private void handleDataPacket(UdpDataPacket packet) {
        String sessionId = packet.getSessionId();
        if (sessionId == null) {
            return;
        }
        
        TransferSession session = activeSessions.get(sessionId);
        if (session == null) {
            logger.warn("收到未知会话的数据包: " + sessionId);
            sendNack(packet.getSender(), sessionId, packet.getBlockNumber());
            return;
        }
        
        if (session.getTransferType() == TransferType.DOWNLOAD) {
            handleDownloadData(session, packet);
        }
    }

    private void handleDownloadData(TransferSession session, UdpDataPacket packet) {
        if (!packet.validateChecksum()) {
            logger.warn("数据包校验失败: block=" + packet.getBlockNumber());
            sendNack(packet.getSender(), session.getSessionId(), packet.getBlockNumber());
            return;
        }
        
        int blockNumber = packet.getBlockNumber();
        
        if (session.getReceivedBlocks().contains(blockNumber)) {
            sendAck(packet.getSender(), session.getSessionId(), blockNumber);
            return;
        }
        
        synchronized (session) {
            try {
                RandomAccessFile raf = session.getRaf();
                if (raf == null) {
                    File tempFile = new File(session.getTempFilePath());
                    raf = new RandomAccessFile(tempFile, "rw");
                    session.setRaf(raf);
                }
                
                raf.seek(packet.getOffset());
                raf.write(packet.getData());
                
                session.getReceivedBlocks().add(blockNumber);
                session.setTransferredSize(session.getTransferredSize() + packet.getDataLength());
                
                checkDownloadCompletion(session);
                
            } catch (IOException e) {
                logger.error("写入文件失败", e);
                session.setStatus(TransferStatus.FAILED);
                session.setErrorMessage(e.getMessage());
                return;
            }
        }
        
        sendAck(packet.getSender(), session.getSessionId(), blockNumber);
        
        if (session.getProgressListener() != null) {
            int progress = session.getProgress();
            session.getProgressListener().onProgress(
                session.getSessionId(),
                session.getFileName(),
                session.getTransferType(),
                progress,
                session.getTransferredSize(),
                session.getStatus(),
                null
            );
        }
    }

    private void checkDownloadCompletion(TransferSession session) {
        int receivedCount = session.getReceivedBlocks().size();
        int totalBlocks = session.getTotalBlocks();
        
        if (receivedCount >= totalBlocks) {
            try {
                completeDownload(session);
            } catch (Exception e) {
                logger.error("完成下载失败", e);
                session.setStatus(TransferStatus.FAILED);
                session.setErrorMessage(e.getMessage());
            }
        }
    }

    private void completeDownload(TransferSession session) throws Exception {
        RandomAccessFile raf = session.getRaf();
        if (raf != null) {
            raf.close();
            session.setRaf(null);
        }
        
        File tempFile = new File(session.getTempFilePath());
        if (tempFile.length() != session.getTotalSize()) {
            throw new IOException("文件大小不匹配: 期望 " + session.getTotalSize() + 
                ", 实际 " + tempFile.length());
        }
        
        File destFile = new File(session.getDestFilePath());
        if (destFile.exists()) {
            destFile.delete();
        }
        
        if (!tempFile.renameTo(destFile)) {
            Files.copy(tempFile.toPath(), destFile.toPath());
            tempFile.delete();
        }
        
        session.setStatus(TransferStatus.COMPLETED);
        
        activeSessions.remove(session.getSessionId());
        
        if (session.getProgressListener() != null) {
            session.getProgressListener().onProgress(
                session.getSessionId(),
                session.getFileName(),
                session.getTransferType(),
                100,
                session.getTotalSize(),
                TransferStatus.COMPLETED,
                null
            );
        }
        
        logger.info("下载完成: sessionId=" + session.getSessionId() + 
            ", fileName=" + session.getFileName());
    }

    private void handleAck(UdpDataPacket packet) {
        String sessionId = packet.getSessionId();
        TransferSession session = activeSessions.get(sessionId);
        
        if (session == null) {
            return;
        }
        
        int blockNumber = packet.getBlockNumber();
        session.getAckedBlocks().add(blockNumber);
        session.getPendingBlocks().remove(blockNumber);
        
        synchronized (session) {
            session.notify();
        }
        
        if (session.getTransferType() == TransferType.UPLOAD) {
            checkUploadCompletion(session);
        }
    }

    private void handleNack(UdpDataPacket packet) {
        String sessionId = packet.getSessionId();
        TransferSession session = activeSessions.get(sessionId);
        
        if (session == null) {
            return;
        }
        
        int blockNumber = packet.getBlockNumber();
        session.getAckedBlocks().remove(blockNumber);
        
        if (session.getTransferType() == TransferType.UPLOAD) {
            resendBlock(session, blockNumber);
        }
    }

    private void checkUploadCompletion(TransferSession session) {
        int ackedCount = session.getAckedBlocks().size();
        int totalBlocks = session.getTotalBlocks();
        
        if (ackedCount >= totalBlocks) {
            try {
                completeUpload(session);
            } catch (Exception e) {
                logger.error("完成上传失败", e);
                session.setStatus(TransferStatus.FAILED);
                session.setErrorMessage(e.getMessage());
            }
        }
    }

    private void completeUpload(TransferSession session) throws Exception {
        RandomAccessFile raf = session.getRaf();
        if (raf != null) {
            raf.close();
            session.setRaf(null);
        }
        
        session.setStatus(TransferStatus.COMPLETED);
        activeSessions.remove(session.getSessionId());
        
        if (session.getProgressListener() != null) {
            session.getProgressListener().onProgress(
                session.getSessionId(),
                session.getFileName(),
                session.getTransferType(),
                100,
                session.getTotalSize(),
                TransferStatus.COMPLETED,
                null
            );
        }
        
        logger.info("上传完成: sessionId=" + session.getSessionId() + 
            ", fileName=" + session.getFileName());
    }

    private void resendBlock(TransferSession session, int blockNumber) {
        try {
            RandomAccessFile raf = session.getRaf();
            if (raf == null) {
                File sourceFile = new File(session.getSourceFilePath());
                raf = new RandomAccessFile(sourceFile, "r");
                session.setRaf(raf);
            }
            
            long offset = (long) blockNumber * session.getBlockSize();
            raf.seek(offset);
            
            int remaining = (int) Math.min(session.getBlockSize(), 
                session.getTotalSize() - offset);
            byte[] data = new byte[remaining];
            raf.readFully(data);
            
            UdpDataPacket packet = new UdpDataPacket(
                session.getSessionId(),
                blockNumber,
                session.getTotalBlocks(),
                offset,
                data
            );
            
            sendPacket(packet);
            
        } catch (Exception e) {
            logger.error("重发数据块失败", e);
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

    private void sendPacket(UdpDataPacket packet) {
        sendPacket(packet, serverAddress);
    }

    private void sendPacket(UdpDataPacket packet, InetSocketAddress recipient) {
        if (channel == null || !channel.isActive()) {
            return;
        }
        
        byte[] data = packet.toByteArray();
        ByteBuf buffer = channel.alloc().buffer(data.length);
        buffer.writeBytes(data);
        
        DatagramPacket datagramPacket = new DatagramPacket(buffer, recipient);
        channel.writeAndFlush(datagramPacket);
    }

    private void checkTimeoutSessions() {
        long now = System.currentTimeMillis();
        
        for (Map.Entry<String, TransferSession> entry : activeSessions.entrySet()) {
            TransferSession session = entry.getValue();
            
            if (session.getStatus() == TransferStatus.TRANSFERRING) {
                checkTimeouts(session);
            }
        }
    }

    private void checkTimeouts(TransferSession session) {
        Set<Integer> pending = new HashSet<>(session.getPendingBlocks());
        for (int block : pending) {
            if (!session.getAckedBlocks().contains(block)) {
                resendBlock(session, block);
            }
        }
    }

    private void closeSession(TransferSession session) throws Exception {
        RandomAccessFile raf = session.getRaf();
        if (raf != null) {
            raf.close();
        }
    }

    public TransferSession createUploadSession(String sessionId, File sourceFile, 
            int serverUdpPort, int blockSize, int windowSize, long resumeOffset,
            TransferProgressListener listener) throws Exception {
        
        if (!sourceFile.exists() || !sourceFile.isFile()) {
            throw new FileNotFoundException("文件不存在: " + sourceFile.getAbsolutePath());
        }
        
        long fileSize = sourceFile.length();
        int totalBlocks = (int) Math.ceil((double) fileSize / blockSize);
        
        TransferSession session = new TransferSession();
        session.setSessionId(sessionId);
        session.setFileName(sourceFile.getName());
        session.setSourceFilePath(sourceFile.getAbsolutePath());
        session.setTotalSize(fileSize);
        session.setTransferType(TransferType.UPLOAD);
        session.setStatus(TransferStatus.TRANSFERRING);
        session.setBlockSize(blockSize);
        session.setTotalBlocks(totalBlocks);
        session.setWindowSize(windowSize);
        session.setTransferredSize(resumeOffset);
        session.setProgressListener(listener);
        
        if (resumeOffset > 0) {
            int startBlock = (int) (resumeOffset / blockSize);
            for (int i = 0; i < startBlock; i++) {
                session.getAckedBlocks().add(i);
            }
        }
        
        activeSessions.put(sessionId, session);
        
        logger.info("上传会话创建: sessionId=" + sessionId + 
            ", fileName=" + sourceFile.getName() + 
            ", resumeOffset=" + resumeOffset);
        
        return session;
    }

    public TransferSession createDownloadSession(String sessionId, String fileName, 
            long fileSize, int blockSize, int windowSize, long resumeOffset,
            File destFile, TransferProgressListener listener) throws Exception {
        
        int totalBlocks = (int) Math.ceil((double) fileSize / blockSize);
        
        String tempFileName = sessionId + "_" + fileName;
        String tempFilePath = config.getTempDirectory() + File.separator + tempFileName;
        
        TransferSession session = new TransferSession();
        session.setSessionId(sessionId);
        session.setFileName(fileName);
        session.setDestFilePath(destFile.getAbsolutePath());
        session.setTempFilePath(tempFilePath);
        session.setTotalSize(fileSize);
        session.setTransferType(TransferType.DOWNLOAD);
        session.setStatus(TransferStatus.TRANSFERRING);
        session.setBlockSize(blockSize);
        session.setTotalBlocks(totalBlocks);
        session.setWindowSize(windowSize);
        session.setTransferredSize(resumeOffset);
        session.setProgressListener(listener);
        
        if (resumeOffset > 0) {
            int startBlock = (int) (resumeOffset / blockSize);
            for (int i = 0; i < startBlock; i++) {
                session.getReceivedBlocks().add(i);
            }
            
            File existingTempFile = new File(tempFilePath);
            if (existingTempFile.exists() && existingTempFile.length() >= resumeOffset) {
                try (RandomAccessFile raf = new RandomAccessFile(existingTempFile, "rw")) {
                    raf.setLength(resumeOffset);
                }
            }
        }
        
        activeSessions.put(sessionId, session);
        
        logger.info("下载会话创建: sessionId=" + sessionId + 
            ", fileName=" + fileName + 
            ", resumeOffset=" + resumeOffset);
        
        return session;
    }

    public void startUpload(TransferSession session) {
        new Thread(() -> {
            try {
                sendUploadData(session);
            } catch (Exception e) {
                logger.error("上传失败", e);
                session.setStatus(TransferStatus.FAILED);
                session.setErrorMessage(e.getMessage());
                
                if (session.getProgressListener() != null) {
                    session.getProgressListener().onProgress(
                        session.getSessionId(),
                        session.getFileName(),
                        session.getTransferType(),
                        session.getProgress(),
                        session.getTransferredSize(),
                        TransferStatus.FAILED,
                        e.getMessage()
                    );
                }
            }
        }).start();
    }

    private void sendUploadData(TransferSession session) throws Exception {
        File sourceFile = new File(session.getSourceFilePath());
        RandomAccessFile raf = new RandomAccessFile(sourceFile, "r");
        session.setRaf(raf);
        
        int windowSize = session.getWindowSize();
        int startBlock = (int) (session.getTransferredSize() / session.getBlockSize());
        
        for (int blockNumber = startBlock; blockNumber < session.getTotalBlocks(); ) {
            int pendingCount = session.getPendingBlocks().size();
            
            while (pendingCount < windowSize && blockNumber < session.getTotalBlocks()) {
                if (session.getAckedBlocks().contains(blockNumber)) {
                    blockNumber++;
                    continue;
                }
                
                sendUploadBlock(session, raf, blockNumber);
                session.getPendingBlocks().add(blockNumber);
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
            
            if (session.getStatus() == TransferStatus.PAUSED) {
                synchronized (session) {
                    while (session.getStatus() == TransferStatus.PAUSED) {
                        session.wait();
                    }
                }
            }
            
            if (session.getStatus() == TransferStatus.CANCELLED) {
                return;
            }
            
            if (session.getProgressListener() != null) {
                int progress = session.getProgress();
                session.getProgressListener().onProgress(
                    session.getSessionId(),
                    session.getFileName(),
                    session.getTransferType(),
                    progress,
                    session.getTransferredSize(),
                    session.getStatus(),
                    null
                );
            }
        }
        
        long waitStart = System.currentTimeMillis();
        while (session.getAckedBlocks().size() < session.getTotalBlocks() &&
               System.currentTimeMillis() - waitStart < config.getUdpTimeout() * 3) {
            synchronized (session) {
                try {
                    session.wait(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void sendUploadBlock(TransferSession session, RandomAccessFile raf, 
                                 int blockNumber) throws Exception {
        long offset = (long) blockNumber * session.getBlockSize();
        raf.seek(offset);
        
        int remaining = (int) Math.min(session.getBlockSize(), 
            session.getTotalSize() - offset);
        byte[] data = new byte[remaining];
        raf.readFully(data);
        
        UdpDataPacket packet = new UdpDataPacket(
            session.getSessionId(),
            blockNumber,
            session.getTotalBlocks(),
            offset,
            data
        );
        
        sendPacket(packet);
        session.setTransferredSize(offset + data.length);
    }

    public void pauseSession(String sessionId) {
        TransferSession session = activeSessions.get(sessionId);
        if (session != null && session.getStatus() == TransferStatus.TRANSFERRING) {
            session.setStatus(TransferStatus.PAUSED);
            
            if (session.getProgressListener() != null) {
                session.getProgressListener().onProgress(
                    sessionId,
                    session.getFileName(),
                    session.getTransferType(),
                    session.getProgress(),
                    session.getTransferredSize(),
                    TransferStatus.PAUSED,
                    null
                );
            }
        }
    }

    public void resumeSession(String sessionId) {
        TransferSession session = activeSessions.get(sessionId);
        if (session != null && session.getStatus() == TransferStatus.PAUSED) {
            session.setStatus(TransferStatus.TRANSFERRING);
            synchronized (session) {
                session.notifyAll();
            }
            
            if (session.getProgressListener() != null) {
                session.getProgressListener().onProgress(
                    sessionId,
                    session.getFileName(),
                    session.getTransferType(),
                    session.getProgress(),
                    session.getTransferredSize(),
                    TransferStatus.TRANSFERRING,
                    null
                );
            }
        }
    }

    public void cancelSession(String sessionId) {
        TransferSession session = activeSessions.remove(sessionId);
        if (session != null) {
            session.setStatus(TransferStatus.CANCELLED);
            synchronized (session) {
                session.notifyAll();
            }
            
            try {
                closeSession(session);
            } catch (Exception e) {
                logger.error("关闭会话失败", e);
            }
            
            if (session.getProgressListener() != null) {
                session.getProgressListener().onProgress(
                    sessionId,
                    session.getFileName(),
                    session.getTransferType(),
                    session.getProgress(),
                    session.getTransferredSize(),
                    TransferStatus.CANCELLED,
                    null
                );
            }
        }
    }

    public TransferSession getSession(String sessionId) {
        return activeSessions.get(sessionId);
    }

    public boolean isRunning() {
        return running;
    }

    @FunctionalInterface
    public interface TransferProgressListener {
        void onProgress(String transferId, String fileName, TransferType type,
                        int progress, long transferredSize, TransferStatus status, String error);
    }

    public static class TransferSession {
        private String sessionId;
        private String fileId;
        private String fileName;
        private String sourceFilePath;
        private String destFilePath;
        private String tempFilePath;
        private String userId;
        private long totalSize;
        private AtomicLong transferredSize = new AtomicLong(0);
        private TransferType transferType;
        private TransferStatus status;
        private int blockSize;
        private int totalBlocks;
        private int windowSize;
        private String errorMessage;
        
        private transient RandomAccessFile raf;
        private final Set<Integer> receivedBlocks = ConcurrentHashMap.newKeySet();
        private final Set<Integer> ackedBlocks = ConcurrentHashMap.newKeySet();
        private final Set<Integer> pendingBlocks = ConcurrentHashMap.newKeySet();
        private transient TransferProgressListener progressListener;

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

        public String getSourceFilePath() {
            return sourceFilePath;
        }

        public void setSourceFilePath(String sourceFilePath) {
            this.sourceFilePath = sourceFilePath;
        }

        public String getDestFilePath() {
            return destFilePath;
        }

        public void setDestFilePath(String destFilePath) {
            this.destFilePath = destFilePath;
        }

        public String getTempFilePath() {
            return tempFilePath;
        }

        public void setTempFilePath(String tempFilePath) {
            this.tempFilePath = tempFilePath;
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(String userId) {
            this.userId = userId;
        }

        public long getTotalSize() {
            return totalSize;
        }

        public void setTotalSize(long totalSize) {
            this.totalSize = totalSize;
        }

        public long getTransferredSize() {
            return transferredSize.get();
        }

        public void setTransferredSize(long transferredSize) {
            this.transferredSize.set(transferredSize);
        }

        public TransferType getTransferType() {
            return transferType;
        }

        public void setTransferType(TransferType transferType) {
            this.transferType = transferType;
        }

        public TransferStatus getStatus() {
            return status;
        }

        public void setStatus(TransferStatus status) {
            this.status = status;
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

        public int getWindowSize() {
            return windowSize;
        }

        public void setWindowSize(int windowSize) {
            this.windowSize = windowSize;
        }

        public String getErrorMessage() {
            return errorMessage;
        }

        public void setErrorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
        }

        public RandomAccessFile getRaf() {
            return raf;
        }

        public void setRaf(RandomAccessFile raf) {
            this.raf = raf;
        }

        public Set<Integer> getReceivedBlocks() {
            return receivedBlocks;
        }

        public Set<Integer> getAckedBlocks() {
            return ackedBlocks;
        }

        public Set<Integer> getPendingBlocks() {
            return pendingBlocks;
        }

        public TransferProgressListener getProgressListener() {
            return progressListener;
        }

        public void setProgressListener(TransferProgressListener progressListener) {
            this.progressListener = progressListener;
        }

        public int getProgress() {
            if (totalSize <= 0) {
                return 0;
            }
            return (int) ((transferredSize.get() * 100L) / totalSize);
        }
    }
}
