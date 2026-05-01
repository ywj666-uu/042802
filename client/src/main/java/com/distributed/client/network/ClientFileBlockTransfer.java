package com.distributed.client.network;

import com.distributed.client.config.NettyClientConfig;
import com.distributed.client.service.FileTransferManager;
import com.distributed.common.model.TransferStatus;
import com.distributed.common.protocol.NettyMessage;
import com.distributed.common.transfer.*;
import io.netty.channel.Channel;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

public class ClientFileBlockTransfer {
    private static final Logger logger = LogManager.getLogger(ClientFileBlockTransfer.class);
    
    private final NettyClientConfig config;
    private final NettyTcpClient tcpClient;
    private final TransferTaskManager taskManager;
    private final TransferStateStore stateStore;
    
    private final Map<String, ClientTransferContext> transferContexts = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> transferLocks = new ConcurrentHashMap<>();
    
    private FileTransferManager.TransferProgressListener progressListener;

    public ClientFileBlockTransfer(NettyClientConfig config, NettyTcpClient tcpClient) {
        this.config = config;
        this.tcpClient = tcpClient;
        this.taskManager = TransferTaskManager.getInstance();
        this.stateStore = TransferStateStore.getInstance();
        
        setupListeners();
    }

    private void setupListeners() {
        taskManager.setProgressListener((transferId, task) -> {
            if (progressListener != null) {
                ClientTransferContext context = transferContexts.get(transferId);
                if (context != null) {
                    progressListener.onProgress(
                        transferId,
                        task.getFileName(),
                        task.getTransferType() == TransferTask.TransferType.UPLOAD ? 
                            com.distributed.common.model.TransferType.UPLOAD : 
                            com.distributed.common.model.TransferType.DOWNLOAD,
                        task.getProgress(),
                        task.getTransferredSize(),
                        convertStatus(task.getStatus()),
                        task.getErrorMessage()
                    );
                }
            }
        });
        
        taskManager.setCompleteListener((transferId, task) -> {
            logger.info("客户端传输完成: transferId=" + transferId);
            cleanupContext(transferId);
        });
        
        taskManager.setErrorListener((transferId, errorMessage) -> {
            logger.error("客户端传输错误: transferId=" + transferId + 
                ", error=" + errorMessage);
            cleanupContext(transferId);
        });
    }

    private TransferStatus convertStatus(TransferTask.TransferStatus status) {
        switch (status) {
            case PENDING: return TransferStatus.PENDING;
            case TRANSFERRING: return TransferStatus.TRANSFERRING;
            case PAUSED: return TransferStatus.PAUSED;
            case COMPLETED: return TransferStatus.COMPLETED;
            case FAILED: return TransferStatus.FAILED;
            case CANCELLED: return TransferStatus.CANCELLED;
            case TIMEOUT: return TransferStatus.FAILED;
            default: return TransferStatus.PENDING;
        }
    }

    @SuppressWarnings("unchecked")
    public String startUpload(File sourceFile, String userId) throws Exception {
        if (!sourceFile.exists() || !sourceFile.isFile()) {
            throw new IllegalArgumentException("文件不存在: " + sourceFile.getAbsolutePath());
        }
        
        String fileName = sourceFile.getName();
        long fileSize = sourceFile.length();
        
        Map<String, Object> requestHeaders = new java.util.HashMap<>();
        requestHeaders.put("fileName", fileName);
        requestHeaders.put("fileSize", fileSize);
        requestHeaders.put("userId", userId);
        
        NettyMessage response = tcpClient.sendMessage(
            com.distributed.common.protocol.MessageType.UPLOAD_REQUEST, 
            requestHeaders, 
            null
        );
        
        if (!response.isSuccess()) {
            throw new Exception("上传请求失败: " + response.getErrorMessage());
        }
        
        Map<String, Object> responseData = (Map<String, Object>) response.getBody();
        String serverTransferId = (String) responseData.get("sessionId");
        int serverUdpPort = ((Number) responseData.get("serverUdpPort")).intValue();
        int serverBlockSize = ((Number) responseData.get("blockSize")).intValue();
        int serverWindowSize = ((Number) responseData.get("windowSize")).intValue();
        long resumeOffset = ((Number) responseData.get("resumeOffset")).longValue();
        
        String transferId = taskManager.createUploadTask(
            serverTransferId,
            fileName,
            fileSize,
            userId,
            sourceFile.getAbsolutePath(),
            null
        );
        
        if (transferId == null) {
            throw new Exception("无法创建上传任务");
        }
        
        ClientTransferContext context = new ClientTransferContext();
        context.transferId = transferId;
        context.fileName = fileName;
        context.sourceFilePath = sourceFile.getAbsolutePath();
        context.totalSize = fileSize;
        context.blockSize = serverBlockSize;
        context.windowSize = serverWindowSize;
        context.serverTransferId = serverTransferId;
        context.serverUdpPort = serverUdpPort;
        
        transferContexts.put(transferId, context);
        transferLocks.put(transferId, new ReentrantLock());
        
        taskManager.setBlockReader(transferId, blockNumber -> {
            return readBlockFromFile(context, blockNumber);
        });
        
        logger.info("上传任务已创建: transferId=" + transferId + 
            ", fileName=" + fileName + 
            ", fileSize=" + fileSize);
        
        if (resumeOffset > 0) {
            int startBlock = (int) (resumeOffset / serverBlockSize);
            TransferTask task = taskManager.getTask(transferId);
            if (task != null) {
                for (int i = 0; i < startBlock; i++) {
                    task.markBlockAcked(i);
                }
                task.setTransferredSize(resumeOffset);
                stateStore.save(transferId, task);
            }
        }
        
        return transferId;
    }

    @SuppressWarnings("unchecked")
    public String startDownload(String fileId, String fileName, long fileSize,
                                 String destPath, String userId) throws Exception {
        
        File destFile = new File(destPath);
        if (destFile.exists() && destFile.isDirectory()) {
            destFile = new File(destFile, fileName);
        }
        
        long resumeOffset = 0;
        if (destFile.exists()) {
            resumeOffset = destFile.length();
        }
        
        Map<String, Object> requestHeaders = new java.util.HashMap<>();
        requestHeaders.put("fileId", fileId);
        requestHeaders.put("userId", userId);
        if (resumeOffset > 0) {
            requestHeaders.put("resumeOffset", resumeOffset);
        }
        
        NettyMessage response = tcpClient.sendMessage(
            com.distributed.common.protocol.MessageType.DOWNLOAD_REQUEST, 
            requestHeaders, 
            null
        );
        
        if (!response.isSuccess()) {
            throw new Exception("下载请求失败: " + response.getErrorMessage());
        }
        
        Map<String, Object> responseData = (Map<String, Object>) response.getBody();
        String serverTransferId = (String) responseData.get("sessionId");
        int serverUdpPort = ((Number) responseData.get("serverUdpPort")).intValue();
        int serverBlockSize = ((Number) responseData.get("blockSize")).intValue();
        int serverWindowSize = ((Number) responseData.get("windowSize")).intValue();
        long actualFileSize = ((Number) responseData.get("fileSize")).longValue();
        String actualFileName = (String) responseData.get("fileName");
        long actualResumeOffset = ((Number) responseData.get("resumeOffset")).longValue();
        
        String transferId = taskManager.createDownloadTask(
            fileId,
            actualFileName,
            actualFileSize,
            userId,
            destFile.getAbsolutePath(),
            null
        );
        
        if (transferId == null) {
            throw new Exception("无法创建下载任务");
        }
        
        ClientTransferContext context = new ClientTransferContext();
        context.transferId = transferId;
        context.fileName = actualFileName;
        context.destFilePath = destFile.getAbsolutePath();
        context.totalSize = actualFileSize;
        context.blockSize = serverBlockSize;
        context.windowSize = serverWindowSize;
        context.serverTransferId = serverTransferId;
        context.serverUdpPort = serverUdpPort;
        
        transferContexts.put(transferId, context);
        transferLocks.put(transferId, new ReentrantLock());
        
        taskManager.setBlockWriter(transferId, block -> {
            writeBlockToFile(context, block);
        });
        
        logger.info("下载任务已创建: transferId=" + transferId + 
            ", fileName=" + actualFileName + 
            ", fileSize=" + actualFileSize);
        
        if (actualResumeOffset > 0) {
            int startBlock = (int) (actualResumeOffset / serverBlockSize);
            TransferTask task = taskManager.getTask(transferId);
            if (task != null) {
                for (int i = 0; i < startBlock; i++) {
                    task.markBlockReceived(i);
                }
                task.setTransferredSize(actualResumeOffset);
                stateStore.save(transferId, task);
            }
        }
        
        return transferId;
    }

    private FileBlockTransferAdapter.FileBlock readBlockFromFile(
            ClientTransferContext context, int blockNumber) throws IOException {
        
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

    private void writeBlockToFile(ClientTransferContext context, 
                                   FileBlockTransferAdapter.FileBlock block) throws IOException {
        
        ReentrantLock lock = transferLocks.get(context.transferId);
        if (lock == null) {
            lock = new ReentrantLock();
            transferLocks.put(context.transferId, lock);
        }
        
        lock.lock();
        try {
            File destFile = new File(context.destFilePath);
            File parentDir = destFile.getParentFile();
            if (parentDir != null && !parentDir.exists()) {
                parentDir.mkdirs();
            }
            
            if (context.raf == null) {
                context.raf = new RandomAccessFile(destFile, "rw");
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

    public void startTransfer(String transferId) {
        taskManager.startTransfer(transferId);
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
        ClientTransferContext context = transferContexts.remove(transferId);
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

    public void setProgressListener(FileTransferManager.TransferProgressListener listener) {
        this.progressListener = listener;
    }

    public void bindChannel(String transferId, Channel channel) {
        taskManager.bindChannel(transferId, channel);
    }

    public void shutdown() {
        taskManager.shutdown();
        
        for (String transferId : transferContexts.keySet()) {
            cleanupContext(transferId);
        }
        
        logger.info("ClientFileBlockTransfer 已关闭");
    }

    private static class ClientTransferContext {
        String transferId;
        String serverTransferId;
        String fileName;
        String sourceFilePath;
        String destFilePath;
        long totalSize;
        long transferredSize = 0;
        int blockSize;
        int windowSize;
        int serverUdpPort;
        RandomAccessFile raf;
        java.util.Set<Integer> receivedBlocks = new java.util.HashSet<>();
    }
}
