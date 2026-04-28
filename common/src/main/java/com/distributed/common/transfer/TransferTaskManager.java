package com.distributed.common.transfer;

import io.netty.channel.Channel;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class TransferTaskManager {
    private static final Logger logger = LogManager.getLogger(TransferTaskManager.class);
    
    private static volatile TransferTaskManager instance;
    
    private final Map<String, TransferTaskContext> taskContexts = new ConcurrentHashMap<>();
    private final Map<String, Channel> sessionChannels = new ConcurrentHashMap<>();
    private final Map<Integer, String> blockToSession = new ConcurrentHashMap<>();
    
    private final FileBlockTransferAdapter transferAdapter;
    private final TransferStateStore stateStore;
    private final HeartbeatManager heartbeatManager;
    
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final Map<String, ReentrantLock> sessionLocks = new ConcurrentHashMap<>();
    
    private final AtomicLong totalUploads = new AtomicLong(0);
    private final AtomicLong totalDownloads = new AtomicLong(0);
    private final AtomicLong totalFailures = new AtomicLong(0);
    
    private int maxConcurrentTransfers = 100;
    private int blockSize = TransferTask.DEFAULT_BLOCK_SIZE;
    private int windowSize = TransferTask.DEFAULT_WINDOW_SIZE;
    
    private TransferProgressListener progressListener;
    private TransferCompleteListener completeListener;
    private TransferErrorListener errorListener;

    private TransferTaskManager() {
        this.transferAdapter = FileBlockTransferAdapter.createDefault();
        this.stateStore = TransferStateStore.getInstance();
        this.heartbeatManager = HeartbeatManager.getInstance();
        this.heartbeatManager.setTransferAdapter(transferAdapter);
        
        setupListeners();
    }

    public static TransferTaskManager getInstance() {
        if (instance == null) {
            synchronized (TransferTaskManager.class) {
                if (instance == null) {
                    instance = new TransferTaskManager();
                }
            }
        }
        return instance;
    }

    private void setupListeners() {
        transferAdapter.setBlockReceivedHandler((sessionId, block) -> {
            handleBlockReceived(sessionId, block);
        });
        
        transferAdapter.setControlPacketHandler(packet -> {
            handleControlPacket(packet);
        });
        
        heartbeatManager.setHeartbeatListener(new HeartbeatManager.HeartbeatListener() {
            @Override
            public void onHeartbeatReceived(String sessionId) {
                TransferTask task = stateStore.get(sessionId);
                if (task != null) {
                    task.updateHeartbeat();
                    stateStore.save(sessionId, task);
                }
            }
            
            @Override
            public void onHeartbeatTimeout(String sessionId, TransferTask task) {
                if (task != null) {
                    task.setStatus(TransferTask.TransferStatus.TIMEOUT);
                    stateStore.save(sessionId, task);
                    
                    if (errorListener != null) {
                        errorListener.onError(sessionId, "心跳超时");
                    }
                }
            }
        });
    }

    public String createUploadTask(String fileId, String fileName, long fileSize, 
                                    String userId, String sourceFilePath, Channel channel) {
        if (getActiveTransferCount() >= maxConcurrentTransfers) {
            logger.warn("超过最大并发传输数限制");
            return null;
        }
        
        String transferId = UUID.randomUUID().toString();
        
        TransferTask task = new TransferTask(
            transferId,
            fileId,
            fileName,
            fileSize,
            blockSize,
            TransferTask.TransferType.UPLOAD
        );
        
        task.setUserId(userId);
        task.setSourceFilePath(sourceFilePath);
        task.setStatus(TransferTask.TransferStatus.PENDING);
        task.setWindowSize(windowSize);
        
        TransferTaskContext context = new TransferTaskContext(task, channel);
        
        taskContexts.put(transferId, context);
        sessionChannels.put(transferId, channel);
        sessionLocks.put(transferId, new ReentrantLock());
        
        stateStore.save(transferId, task);
        heartbeatManager.registerSession(transferId, channel, task);
        
        totalUploads.incrementAndGet();
        
        logger.info("上传任务已创建: transferId=" + transferId + 
            ", fileName=" + fileName + 
            ", fileSize=" + fileSize);
        
        return transferId;
    }

    public String createDownloadTask(String fileId, String fileName, long fileSize,
                                      String userId, String destFilePath, Channel channel) {
        if (getActiveTransferCount() >= maxConcurrentTransfers) {
            logger.warn("超过最大并发传输数限制");
            return null;
        }
        
        String transferId = UUID.randomUUID().toString();
        
        TransferTask task = new TransferTask(
            transferId,
            fileId,
            fileName,
            fileSize,
            blockSize,
            TransferTask.TransferType.DOWNLOAD
        );
        
        task.setUserId(userId);
        task.setDestFilePath(destFilePath);
        task.setStatus(TransferTask.TransferStatus.PENDING);
        task.setWindowSize(windowSize);
        
        TransferTaskContext context = new TransferTaskContext(task, channel);
        
        taskContexts.put(transferId, context);
        sessionChannels.put(transferId, channel);
        sessionLocks.put(transferId, new ReentrantLock());
        
        stateStore.save(transferId, task);
        heartbeatManager.registerSession(transferId, channel, task);
        
        totalDownloads.incrementAndGet();
        
        logger.info("下载任务已创建: transferId=" + transferId + 
            ", fileName=" + fileName + 
            ", fileSize=" + fileSize);
        
        return transferId;
    }

    public boolean resumeTransfer(String transferId) {
        TransferTask task = stateStore.get(transferId);
        if (task == null) {
            logger.warn("任务不存在: " + transferId);
            return false;
        }
        
        TransferTaskContext context = taskContexts.get(transferId);
        if (context == null) {
            Channel channel = sessionChannels.get(transferId);
            if (channel == null) {
                logger.warn("无法恢复传输: channel不存在");
                return false;
            }
            context = new TransferTaskContext(task, channel);
            taskContexts.put(transferId, context);
        }
        
        task.setStatus(TransferTask.TransferStatus.TRANSFERRING);
        stateStore.save(transferId, task);
        
        logger.info("传输已恢复: transferId=" + transferId + 
            ", lastAckedBlock=" + task.getLastAckedBlock() +
            ", progress=" + task.getProgress() + "%");
        
        return true;
    }

    public void startTransfer(String transferId) {
        TransferTask task = stateStore.get(transferId);
        if (task == null) {
            return;
        }
        
        task.setStatus(TransferTask.TransferStatus.TRANSFERRING);
        stateStore.save(transferId, task);
        
        if (task.getTransferType() == TransferTask.TransferType.UPLOAD) {
            executor.submit(() -> startUpload(transferId));
        } else {
            executor.submit(() -> startDownload(transferId));
        }
        
        notifyProgress(transferId, task);
    }

    private void startUpload(String transferId) {
        TransferTask task = stateStore.get(transferId);
        TransferTaskContext context = taskContexts.get(transferId);
        if (task == null || context == null) {
            return;
        }
        
        ReentrantLock lock = sessionLocks.get(transferId);
        if (lock == null) {
            lock = new ReentrantLock();
            sessionLocks.put(transferId, lock);
        }
        
        lock.lock();
        try {
            while (task.getStatus() == TransferTask.TransferStatus.TRANSFERRING &&
                   !task.isComplete()) {
                
                while (task.canSendMore() && !task.isComplete()) {
                    int blockNumber = task.getNextBlockToSend();
                    if (blockNumber < 0) {
                        break;
                    }
                    
                    if (context.blockReader != null) {
                        try {
                            FileBlockTransferAdapter.FileBlock block = 
                                context.blockReader.readBlock(blockNumber);
                            
                            if (block != null) {
                                transferAdapter.sendBlock(context.channel, block, transferId);
                                task.markBlockSent(blockNumber);
                                logger.trace("已发送块: transferId=" + transferId + 
                                    ", block=" + blockNumber);
                            }
                        } catch (IOException e) {
                            logger.error("读取块失败: transferId=" + transferId + 
                                ", block=" + blockNumber, e);
                            handleError(transferId, "读取块失败: " + e.getMessage());
                            return;
                        }
                    }
                }
                
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                
                checkTimeouts(task, context);
                notifyProgress(transferId, task);
            }
            
            if (task.isComplete()) {
                completeTransfer(transferId);
            }
            
        } finally {
            lock.unlock();
        }
    }

    private void startDownload(String transferId) {
        TransferTask task = stateStore.get(transferId);
        TransferTaskContext context = taskContexts.get(transferId);
        if (task == null || context == null) {
            return;
        }
        
        while (task.getStatus() == TransferTask.TransferStatus.TRANSFERRING &&
               !task.isComplete()) {
            
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            
            notifyProgress(transferId, task);
        }
        
        if (task.isComplete()) {
            completeTransfer(transferId);
        }
    }

    private void handleBlockReceived(String sessionId, FileBlockTransferAdapter.FileBlock block) {
        TransferTask task = stateStore.get(sessionId);
        TransferTaskContext context = taskContexts.get(sessionId);
        
        if (task == null) {
            logger.warn("收到未知任务的块: sessionId=" + sessionId + 
                ", block=" + block.getBlockNumber());
            return;
        }
        
        if (!block.validateChecksum()) {
            logger.warn("块校验失败: sessionId=" + sessionId + 
                ", block=" + block.getBlockNumber());
            sendNack(sessionId, block.getBlockNumber(), 1);
            return;
        }
        
        ReentrantLock lock = sessionLocks.get(sessionId);
        if (lock == null) {
            lock = new ReentrantLock();
            sessionLocks.put(sessionId, lock);
        }
        
        lock.lock();
        try {
            if (task.isBlockReceived(block.getBlockNumber())) {
                sendAck(sessionId, block.getBlockNumber());
                return;
            }
            
            if (context.blockWriter != null) {
                try {
                    context.blockWriter.writeBlock(block);
                } catch (IOException e) {
                    logger.error("写入块失败: sessionId=" + sessionId, e);
                    handleError(sessionId, "写入块失败: " + e.getMessage());
                    return;
                }
            }
            
            task.markBlockReceived(block.getBlockNumber());
            stateStore.save(sessionId, task);
            
            sendAck(sessionId, block.getBlockNumber());
            
            logger.trace("已接收块: sessionId=" + sessionId + 
                ", block=" + block.getBlockNumber() + 
                ", progress=" + task.getProgress() + "%");
            
            if (task.isComplete()) {
                completeTransfer(sessionId);
            }
            
        } finally {
            lock.unlock();
        }
    }

    private void handleControlPacket(FileBlockTransferAdapter.ControlPacket packet) {
        String sessionId = packet.getSessionId();
        TransferTask task = stateStore.get(sessionId);
        
        if (task == null) {
            return;
        }
        
        switch (packet.getType()) {
            case ACK:
                int ackedBlock = packet.getValue();
                task.markBlockAcked(ackedBlock);
                stateStore.save(sessionId, task);
                logger.trace("收到ACK: sessionId=" + sessionId + ", block=" + ackedBlock);
                break;
                
            case NACK:
                int nackBlock = packet.getValue();
                int reason = packet.getExtra();
                logger.warn("收到NACK: sessionId=" + sessionId + 
                    ", block=" + nackBlock + 
                    ", reason=" + reason);
                handleNack(sessionId, nackBlock, reason);
                break;
                
            case HEARTBEAT:
                heartbeatManager.onHeartbeatReceived(sessionId);
                break;
                
            case PAUSE:
                pauseTransfer(sessionId);
                break;
                
            case RESUME:
                resumeTransfer(sessionId);
                break;
                
            case CANCEL:
                cancelTransfer(sessionId);
                break;
                
            case STATUS:
                TransferTask.TransferStatus status = 
                    TransferTask.TransferStatus.values()[packet.getValue()];
                task.setStatus(status);
                stateStore.save(sessionId, task);
                break;
                
            default:
                break;
        }
    }

    private void handleNack(String sessionId, int blockNumber, int reason) {
        TransferTask task = stateStore.get(sessionId);
        TransferTaskContext context = taskContexts.get(sessionId);
        
        if (task == null || context == null) {
            return;
        }
        
        if (!task.canRetry(blockNumber)) {
            handleError(sessionId, "块 " + blockNumber + " 超过最大重试次数");
            return;
        }
        
        task.incrementRetryCount(blockNumber);
        
        if (context.blockReader != null) {
            try {
                FileBlockTransferAdapter.FileBlock block = 
                    context.blockReader.readBlock(blockNumber);
                if (block != null) {
                    transferAdapter.sendBlock(context.channel, block, sessionId);
                    task.markBlockSent(blockNumber);
                    logger.info("重传块: sessionId=" + sessionId + 
                        ", block=" + blockNumber + 
                        ", retry=" + task.getRetryCount(blockNumber));
                }
            } catch (IOException e) {
                logger.error("重传块失败: sessionId=" + sessionId, e);
            }
        }
    }

    private void checkTimeouts(TransferTask task, TransferTaskContext context) {
        Set<Integer> timeoutBlocks = task.getTimeoutBlocks();
        for (int blockNumber : timeoutBlocks) {
            if (task.canRetry(blockNumber)) {
                handleNack(task.getTransferId(), blockNumber, 2);
            } else {
                handleError(task.getTransferId(), "超时且无法重试: block=" + blockNumber);
                break;
            }
        }
    }

    private void sendAck(String sessionId, int blockNumber) {
        Channel channel = sessionChannels.get(sessionId);
        if (channel != null && channel.isActive()) {
            transferAdapter.sendAck(channel, sessionId, blockNumber);
        }
    }

    private void sendNack(String sessionId, int blockNumber, int reason) {
        Channel channel = sessionChannels.get(sessionId);
        if (channel != null && channel.isActive()) {
            transferAdapter.sendNack(channel, sessionId, blockNumber, reason);
        }
    }

    private void completeTransfer(String transferId) {
        TransferTask task = stateStore.get(transferId);
        if (task == null) {
            return;
        }
        
        task.complete();
        stateStore.save(transferId, task);
        
        heartbeatManager.unregisterSession(transferId);
        taskContexts.remove(transferId);
        sessionLocks.remove(transferId);
        
        if (completeListener != null) {
            completeListener.onComplete(transferId, task);
        }
        
        logger.info("传输完成: transferId=" + transferId + 
            ", fileName=" + task.getFileName() + 
            ", fileSize=" + task.getTotalSize());
    }

    public void pauseTransfer(String transferId) {
        TransferTask task = stateStore.get(transferId);
        if (task != null) {
            task.pause();
            stateStore.save(transferId, task);
            
            Channel channel = sessionChannels.get(transferId);
            if (channel != null && channel.isActive()) {
                transferAdapter.sendControlPacket(
                    channel, 
                    transferId, 
                    FileBlockTransferAdapter.ControlType.PAUSE, 
                    0, 0, null
                );
            }
            
            logger.info("传输已暂停: transferId=" + transferId);
            notifyProgress(transferId, task);
        }
    }

    public void cancelTransfer(String transferId) {
        TransferTask task = stateStore.get(transferId);
        if (task != null) {
            task.cancel();
            stateStore.save(transferId, task);
            
            Channel channel = sessionChannels.get(transferId);
            if (channel != null && channel.isActive()) {
                transferAdapter.sendControlPacket(
                    channel, 
                    transferId, 
                    FileBlockTransferAdapter.ControlType.CANCEL, 
                    0, 0, null
                );
            }
            
            heartbeatManager.unregisterSession(transferId);
            taskContexts.remove(transferId);
            sessionLocks.remove(transferId);
            
            logger.info("传输已取消: transferId=" + transferId);
        }
    }

    private void handleError(String transferId, String errorMessage) {
        TransferTask task = stateStore.get(transferId);
        if (task != null) {
            task.fail(errorMessage);
            stateStore.save(transferId, task);
            
            totalFailures.incrementAndGet();
            
            if (errorListener != null) {
                errorListener.onError(transferId, errorMessage);
            }
            
            logger.error("传输失败: transferId=" + transferId + 
                ", error=" + errorMessage);
        }
    }

    private void notifyProgress(String transferId, TransferTask task) {
        if (progressListener != null) {
            progressListener.onProgress(transferId, task);
        }
    }

    public void setBlockReader(String transferId, BlockReader reader) {
        TransferTaskContext context = taskContexts.get(transferId);
        if (context != null) {
            context.blockReader = reader;
        }
    }

    public void setBlockWriter(String transferId, BlockWriter writer) {
        TransferTaskContext context = taskContexts.get(transferId);
        if (context != null) {
            context.blockWriter = writer;
        }
    }

    public TransferTask getTask(String transferId) {
        return stateStore.get(transferId);
    }

    public List<TransferTask> getAllTasks() {
        return stateStore.getAll();
    }

    public List<TransferTask> getResumableTasks() {
        return stateStore.getResumableTransfers();
    }

    public int getActiveTransferCount() {
        int count = 0;
        for (TransferTask task : stateStore.getAll()) {
            if (task.getStatus() == TransferTask.TransferStatus.TRANSFERRING) {
                count++;
            }
        }
        return count;
    }

    public void bindChannel(String transferId, Channel channel) {
        sessionChannels.put(transferId, channel);
        
        TransferTask task = stateStore.get(transferId);
        if (task != null) {
            heartbeatManager.registerSession(transferId, channel, task);
        }
    }

    public void shutdown() {
        for (String transferId : taskContexts.keySet()) {
            TransferTask task = stateStore.get(transferId);
            if (task != null && 
                task.getStatus() == TransferTask.TransferStatus.TRANSFERRING) {
                pauseTransfer(transferId);
            }
        }
        
        executor.shutdown();
        heartbeatManager.shutdown();
        
        logger.info("TransferTaskManager 已关闭");
    }

    public FileBlockTransferAdapter getTransferAdapter() {
        return transferAdapter;
    }

    public TransferStateStore getStateStore() {
        return stateStore;
    }

    public HeartbeatManager getHeartbeatManager() {
        return heartbeatManager;
    }

    public void setProgressListener(TransferProgressListener listener) {
        this.progressListener = listener;
    }

    public void setCompleteListener(TransferCompleteListener listener) {
        this.completeListener = listener;
    }

    public void setErrorListener(TransferErrorListener listener) {
        this.errorListener = listener;
    }

    public int getMaxConcurrentTransfers() {
        return maxConcurrentTransfers;
    }

    public void setMaxConcurrentTransfers(int maxConcurrentTransfers) {
        this.maxConcurrentTransfers = maxConcurrentTransfers;
    }

    public int getBlockSize() {
        return blockSize;
    }

    public void setBlockSize(int blockSize) {
        this.blockSize = blockSize;
    }

    public int getWindowSize() {
        return windowSize;
    }

    public void setWindowSize(int windowSize) {
        this.windowSize = windowSize;
    }

    public long getTotalUploads() {
        return totalUploads.get();
    }

    public long getTotalDownloads() {
        return totalDownloads.get();
    }

    public long getTotalFailures() {
        return totalFailures.get();
    }

    @FunctionalInterface
    public interface BlockReader {
        FileBlockTransferAdapter.FileBlock readBlock(int blockNumber) throws IOException;
    }

    @FunctionalInterface
    public interface BlockWriter {
        void writeBlock(FileBlockTransferAdapter.FileBlock block) throws IOException;
    }

    @FunctionalInterface
    public interface TransferProgressListener {
        void onProgress(String transferId, TransferTask task);
    }

    @FunctionalInterface
    public interface TransferCompleteListener {
        void onComplete(String transferId, TransferTask task);
    }

    @FunctionalInterface
    public interface TransferErrorListener {
        void onError(String transferId, String errorMessage);
    }

    private static class TransferTaskContext {
        final TransferTask task;
        final Channel channel;
        BlockReader blockReader;
        BlockWriter blockWriter;

        TransferTaskContext(TransferTask task, Channel channel) {
            this.task = task;
            this.channel = channel;
        }
    }
}
