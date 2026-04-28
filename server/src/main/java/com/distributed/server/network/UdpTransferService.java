package com.distributed.server.network;

import com.distributed.common.model.*;
import com.distributed.common.protocol.UdpDataPacket;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.service.FileService;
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

public class UdpTransferService {
    private static final Logger logger = LogManager.getLogger(UdpTransferService.class);
    
    private final NettyServerConfig config;
    private final FileService fileService;
    private final TransferSessionDao transferSessionDao;
    
    private EventLoopGroup group;
    private DatagramChannel channel;
    private boolean running = false;
    
    private final Map<String, UdpTransferSession> activeSessions = new ConcurrentHashMap<>();
    private final Map<String, InetSocketAddress> sessionAddresses = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    
    private final String fileStorageDir;

    public UdpTransferService(NettyServerConfig config, FileService fileService, 
                               TransferSessionDao transferSessionDao) {
        this.config = config;
        this.fileService = fileService;
        this.transferSessionDao = transferSessionDao;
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
                .option(ChannelOption.SO_RCVBUF, 1024 * 1024)
                .option(ChannelOption.SO_SNDBUF, 1024 * 1024)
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
            
            checkUploadCompletion(session);
        }
        
        sendAck(packet.getSender(), session.getSessionId(), blockNumber);
        
        int progress = session.getProgress();
        if (progress % 10 == 0 || packet.isLast()) {
            transferSessionDao.updateProgress(session.getSessionId(), 
                session.getTransferredSize(), session.getReceivedBlocks());
        }
    }

    private void checkUploadCompletion(UdpTransferSession session) {
        int receivedCount = session.getReceivedBlocks().size();
        int totalBlocks = session.getTotalBlocks();
        
        if (receivedCount >= totalBlocks) {
            try {
                completeUpload(session);
            } catch (Exception e) {
                logger.error("完成上传失败", e);
            }
        }
    }

    private void completeUpload(UdpTransferSession session) throws Exception {
        RandomAccessFile raf = session.getRaf();
        if (raf != null) {
            raf.close();
            session.setRaf(null);
        }
        
        File tempFile = new File(session.getTempFilePath());
        if (tempFile.length() != session.getTotalSize()) {
            throw new IOException("文件大小不匹配");
        }
        
        FileMetadata metadata = fileService.uploadFile(
            session.getFileName(), session.getTotalSize(), session.getUserId()
        );
        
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
        
        logger.info("上传完成: sessionId=" + session.getSessionId() + 
            ", fileName=" + session.getFileName());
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
        session.getAckedBlocks().add(blockNumber);
        session.getPendingBlocks().remove(blockNumber);
        
        synchronized (session) {
            session.notify();
        }
        
        if (session.getTransferType() == TransferType.DOWNLOAD) {
            checkDownloadCompletion(session);
        }
    }

    private void handleNack(UdpDataPacket packet) {
        String sessionId = packet.getSessionId();
        UdpTransferSession session = activeSessions.get(sessionId);
        
        if (session == null) {
            return;
        }
        
        int blockNumber = packet.getBlockNumber();
        session.getAckedBlocks().remove(blockNumber);
        
        if (session.getTransferType() == TransferType.DOWNLOAD) {
            resendBlock(session, blockNumber);
        }
    }

    private void checkDownloadCompletion(UdpTransferSession session) {
        int ackedCount = session.getAckedBlocks().size();
        int totalBlocks = session.getTotalBlocks();
        
        if (ackedCount >= totalBlocks) {
            try {
                completeDownload(session);
            } catch (Exception e) {
                logger.error("完成下载失败", e);
            }
        }
    }

    private void completeDownload(UdpTransferSession session) throws Exception {
        RandomAccessFile raf = session.getRaf();
        if (raf != null) {
            raf.close();
            session.setRaf(null);
        }
        
        session.setStatus(TransferStatus.COMPLETED);
        transferSessionDao.completeSession(session.getSessionId());
        
        activeSessions.remove(session.getSessionId());
        sessionAddresses.remove(session.getSessionId());
        
        logger.info("下载完成: sessionId=" + session.getSessionId() + 
            ", fileName=" + session.getFileName());
    }

    private void resendBlock(UdpTransferSession session, int blockNumber) {
        try {
            RandomAccessFile raf = session.getRaf();
            if (raf == null) {
                File file = new File(session.getSourceFilePath());
                raf = new RandomAccessFile(file, "r");
                session.setRaf(raf);
            }
            
            long offset = (long) blockNumber * config.getBlockSize();
            raf.seek(offset);
            
            int remaining = (int) Math.min(config.getBlockSize(), 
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
            
            sendPacket(packet, sessionAddresses.get(session.getSessionId()));
            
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
        
        if (resumeOffset > 0) {
            int startBlock = (int) (resumeOffset / config.getBlockSize());
            for (int i = 0; i < startBlock; i++) {
                session.getReceivedBlocks().add(i);
            }
        }
        
        transferSessionDao.createSessionFromUdpSession(session);
        activeSessions.put(sessionId, session);
        
        logger.info("上传会话创建: sessionId=" + sessionId + 
            ", fileName=" + fileName + 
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
        
        transferSessionDao.createSessionFromUdpSession(session);
        activeSessions.put(sessionId, session);
        
        logger.info("下载会话创建: sessionId=" + sessionId + 
            ", fileId=" + fileId + 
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
        }).start();
    }

    private void sendDownloadData(UdpTransferSession session) throws Exception {
        File sourceFile = new File(session.getSourceFilePath());
        RandomAccessFile raf = new RandomAccessFile(sourceFile, "r");
        session.setRaf(raf);
        
        int windowSize = config.getWindowSize();
        int startBlock = (int) (session.getTransferredSize() / config.getBlockSize());
        
        for (int blockNumber = startBlock; blockNumber < session.getTotalBlocks(); ) {
            int pendingCount = session.getPendingBlocks().size();
            
            while (pendingCount < windowSize && blockNumber < session.getTotalBlocks()) {
                if (session.getAckedBlocks().contains(blockNumber)) {
                    blockNumber++;
                    continue;
                }
                
                sendDownloadBlock(session, raf, blockNumber);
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

    private void sendDownloadBlock(UdpTransferSession session, RandomAccessFile raf, 
                                    int blockNumber) throws Exception {
        long offset = (long) blockNumber * config.getBlockSize();
        raf.seek(offset);
        
        int remaining = (int) Math.min(config.getBlockSize(), 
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
        
        InetSocketAddress clientAddress = sessionAddresses.get(session.getSessionId());
        if (clientAddress != null) {
            sendPacket(packet, clientAddress);
        }
        
        session.getPendingBlocks().add(blockNumber);
    }

    private void checkTimeouts(UdpTransferSession session) {
        Set<Integer> pending = new HashSet<>(session.getPendingBlocks());
        for (int block : pending) {
            if (block >= session.getAckedBlocks().size()) {
                resendBlock(session, block);
            }
        }
    }

    private void checkTimeoutSessions() {
        long now = System.currentTimeMillis();
        
        for (Map.Entry<String, UdpTransferSession> entry : activeSessions.entrySet()) {
            UdpTransferSession session = entry.getValue();
            
            if (session.getStatus() == TransferStatus.TRANSFERRING) {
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
        RandomAccessFile raf = session.getRaf();
        if (raf != null) {
            raf.close();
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
}
