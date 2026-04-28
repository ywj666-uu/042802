package com.distributed.server.network;

import com.distributed.common.model.TransferStatus;
import com.distributed.common.transfer.*;
import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.storage.FileStorageService;
import io.netty.channel.Channel;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

public class ServerFileBlockTransfer {
    private static final Logger logger = LogManager.getLogger(ServerFileBlockTransfer.class);
    
    private final NettyServerConfig config;
    private final FileStorageService fileStorageService;
    private final TransferTaskManager taskManager;
    private final TransferStateStore stateStore;
    
    private final Map<String, ServerTransferContext> transferContexts = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> transferLocks = new ConcurrentHashMap<>();

    public ServerFileBlockTransfer(NettyServerConfig config, FileStorageService fileStorageService) {
        this.config = config;
        this.fileStorageService = fileStorageService;
        this.taskManager = TransferTaskManager.getInstance();
        this.stateStore = TransferStateStore.getInstance();
        
        setupListeners();
    }

    private void setupListeners() {
        taskManager.setProgressListener((transferId, task) -> {
            logger.debug("传输进度: transferId=" + transferId + 
                ", progress=" + task.getProgress() + "%" +
                ", transferred=" + task.getTransferredSize());
        });
        
        taskManager.setCompleteListener((transferId, task) -> {
            logger.info("传输完成: transferId=" + transferId + 
                ", fileName=" + task.getFileName() +
                ", fileSize=" + task.getTotalSize());
            
            cleanupContext(transferId);
        });
        
        taskManager.setErrorListener((transferId, errorMessage) -> {
            logger.error("传输错误: transferId=" + transferId + 
                ", error=" + errorMessage);
            
            cleanupContext(transferId);
        });
    }

    public String startUploadSession(String fileId, String fileName, long fileSize,
                                      String userId, String destFilePath, Channel channel) {
        String transferId = taskManager.createUploadTask(
            fileId, 
            fileName, 
            fileSize, 
            userId, 
            destFilePath, 
            channel
        );
        
        if (transferId == null) {
            return null;
        }
        
        ServerTransferContext context = new ServerTransferContext();
        context.transferId = transferId;
        context.filePath = destFilePath;
        context.destFilePath = destFilePath;
        context.totalSize = fileSize;
        context.blockSize = config.getBlockSize();
        context.transferType = TransferTask.TransferType.UPLOAD;
        context.status = TransferStatus.PENDING;
        
        transferContexts.put(transferId, context);
        transferLocks.put(transferId, new ReentrantLock());
        
        taskManager.setBlockWriter(transferId, block -> {
            writeBlockToFile(context, block);
        });
        
        logger.info("上传会话已创建: transferId=" + transferId + 
            ", fileName=" + fileName + 
            ", destPath=" + destFilePath);
        
        return transferId;
    }

    public String startDownloadSession(String fileId, String fileName, String filePath,
                                        String userId, Channel channel) {
        long fileSize = fileStorageService.getFileSize(filePath);
        if (fileSize <= 0) {
            logger.error("文件不存在或大小为0: " + filePath);
            return null;
        }
        
        String transferId = taskManager.createDownloadTask(
            fileId, 
            fileName, 
            fileSize, 
            userId, 
            filePath, 
            channel
        );
        
        if (transferId == null) {
            return null;
        }
        
        ServerTransferContext context = new ServerTransferContext();
        context.transferId = transferId;
        context.filePath = filePath;
        context.sourceFilePath = filePath;
        context.totalSize = fileSize;
        context.blockSize = config.getBlockSize();
        context.transferType = TransferTask.TransferType.DOWNLOAD;
        context.status = TransferStatus.PENDING;
        
        transferContexts.put(transferId, context);
        transferLocks.put(transferId, new ReentrantLock());
        
        taskManager.setBlockReader(transferId, blockNumber -> {
            return readBlockFromFile(context, blockNumber);
        });
        
        logger.info("下载会话已创建: transferId=" + transferId + 
            ", fileName=" + fileName + 
            ", sourcePath=" + filePath);
        
        return transferId;
    }

    public void sendDownloadData(String transferId) {
        taskManager.startTransfer(transferId);
    }

    private FileBlockTransferAdapter.FileBlock readBlockFromFile(
            ServerTransferContext context, int blockNumber) throws IOException {
        
        ReentrantLock lock = transferLocks.get(context.transferId);
        if (lock == null) {
            lock = new ReentrantLock();
            transferLocks.put(context.transferId, lock);
        }
        
        lock.lock();
        try {
            if (context.raf == null) {
                context.raf = new RandomAccessFile(context.sourceFilePath, "r");
            }
            
            long offset = (long) blockNumber * context.blockSize;
            int totalBlocks = (int) Math.ceil((double) context.totalSize / context.blockSize);
            
            if (offset >= context.totalSize) {
                return null;
            }
            
            int actualLength = (int) Math.min(context.blockSize, context.totalSize - offset);
            boolean isLast = (blockNumber + 1) * context.blockSize >= context.totalSize;
            
            context.raf.seek(offset);
            byte[] data = new byte[actualLength];
            context.raf.readFully(data);
            
            return new FileBlockTransferAdapter.FileBlock(
                blockNumber, 
                totalBlocks, 
                offset, 
                actualLength, 
                data, 
                isLast
            );
            
        } finally {
            lock.unlock();
        }
    }

    private void writeBlockToFile(ServerTransferContext context, 
                                   FileBlockTransferAdapter.FileBlock block) throws IOException {
        
        ReentrantLock lock = transferLocks.get(context.transferId);
        if (lock == null) {
            lock = new ReentrantLock();
            transferLocks.put(context.transferId, lock);
        }
        
        lock.lock();
        try {
            if (context.raf == null) {
                context.raf = new RandomAccessFile(context.destFilePath, "rw");
            }
            
            context.raf.seek(block.getFileOffset());
            context.raf.write(block.getData());
            
            context.transferredSize += block.getDataLength();
            context.receivedBlocks.add(block.getBlockNumber());
            
            logger.trace("写入块: transferId=" + context.transferId + 
                ", block=" + block.getBlockNumber() + 
                ", offset=" + block.getFileOffset() + 
                ", length=" + block.getDataLength());
            
        } finally {
            lock.unlock();
        }
    }

    public boolean verifyTransfer(String transferId) {
        ServerTransferContext context = transferContexts.get(transferId);
        if (context == null) {
            return false;
        }
        
        try {
            fileStorageService.verifyFileIntegrity(context.destFilePath, context.totalSize);
            return true;
        } catch (IOException e) {
            logger.error("文件完整性验证失败: transferId=" + transferId, e);
            return false;
        }
    }

    public void pauseTransfer(String transferId) {
        taskManager.pauseTransfer(transferId);
    }

    public void resumeTransfer(String transferId) {
        if (taskManager.resumeTransfer(transferId)) {
            taskManager.startTransfer(transferId);
        }
    }

    public void cancelTransfer(String transferId) {
        taskManager.cancelTransfer(transferId);
        cleanupContext(transferId);
    }

    private void cleanupContext(String transferId) {
        ServerTransferContext context = transferContexts.remove(transferId);
        if (context != null) {
            try {
                if (context.raf != null) {
                    context.raf.close();
                }
            } catch (IOException e) {
                logger.warn("关闭文件失败: transferId=" + transferId, e);
            }
        }
        transferLocks.remove(transferId);
    }

    public TransferTask getTransferTask(String transferId) {
        return taskManager.getTask(transferId);
    }

    public java.util.List<TransferTask> getAllTransfers() {
        return taskManager.getAllTasks();
    }

    public java.util.List<TransferTask> getResumableTransfers() {
        return taskManager.getResumableTasks();
    }

    public void shutdown() {
        taskManager.shutdown();
        
        for (String transferId : transferContexts.keySet()) {
            cleanupContext(transferId);
        }
        
        logger.info("ServerFileBlockTransfer 已关闭");
    }

    private static class ServerTransferContext {
        String transferId;
        String filePath;
        String sourceFilePath;
        String destFilePath;
        long totalSize;
        long transferredSize = 0;
        int blockSize;
        TransferTask.TransferType transferType;
        TransferStatus status;
        RandomAccessFile raf;
        java.util.Set<Integer> receivedBlocks = new java.util.HashSet<>();
    }
}
