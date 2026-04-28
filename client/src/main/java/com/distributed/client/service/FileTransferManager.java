package com.distributed.client.service;

import com.distributed.client.config.NettyClientConfig;
import com.distributed.client.network.NettyTcpClient;
import com.distributed.client.network.UdpTransferClient;
import com.distributed.common.model.*;
import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.NettyMessage;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class FileTransferManager {
    private final NettyTcpClient tcpClient;
    private final UdpTransferClient udpClient;
    private final NettyClientConfig config;
    
    private final Map<String, TransferTask> activeTransfers = new ConcurrentHashMap<>();
    private final List<TransferProgressListener> progressListeners = new ArrayList<>();

    public FileTransferManager(NettyTcpClient tcpClient, UdpTransferClient udpClient, 
                                 NettyClientConfig config) {
        this.tcpClient = tcpClient;
        this.udpClient = udpClient;
        this.config = config;
        
        createDirectories();
    }

    private void createDirectories() {
        try {
            Path downloadPath = Paths.get(config.getDownloadDirectory());
            Path tempPath = Paths.get(config.getTempDirectory());
            
            Files.createDirectories(downloadPath);
            Files.createDirectories(tempPath);
        } catch (Exception e) {
            System.err.println("创建目录失败: " + e.getMessage());
        }
    }

    public void addProgressListener(TransferProgressListener listener) {
        synchronized (progressListeners) {
            progressListeners.add(listener);
        }
    }

    public void removeProgressListener(TransferProgressListener listener) {
        synchronized (progressListeners) {
            progressListeners.remove(listener);
        }
    }

    private void notifyProgress(String transferId, String fileName, TransferType type, 
                                 int progress, long transferredSize, TransferStatus status, String error) {
        List<TransferProgressListener> listeners;
        synchronized (progressListeners) {
            listeners = new ArrayList<>(progressListeners);
        }
        
        for (TransferProgressListener listener : listeners) {
            listener.onProgress(transferId, fileName, type, progress, transferredSize, status, error);
        }
    }

    public String uploadFile(File file) throws Exception {
        if (!file.exists() || !file.isFile()) {
            throw new IllegalArgumentException("文件不存在: " + file.getAbsolutePath());
        }
        
        String transferId = UUID.randomUUID().toString();
        TransferTask task = new TransferTask(transferId, file, TransferType.UPLOAD);
        activeTransfers.put(transferId, task);
        
        new Thread(() -> {
            try {
                executeUpload(task);
            } catch (Exception e) {
                task.setStatus(TransferStatus.FAILED);
                task.setErrorMessage(e.getMessage());
                notifyProgress(task.getTransferId(), task.getFileName(), TransferType.UPLOAD,
                    task.getProgress(), task.getTransferredSize(), TransferStatus.FAILED, e.getMessage());
            }
        }).start();
        
        return transferId;
    }

    @SuppressWarnings("unchecked")
    private void executeUpload(TransferTask task) throws Exception {
        File file = task.getFile();
        String fileName = file.getName();
        long fileSize = file.length();
        
        long resumeOffset = 0;
        
        Map<String, Object> headers = new HashMap<>();
        headers.put("fileName", fileName);
        headers.put("fileSize", fileSize);
        
        if (resumeOffset > 0) {
            headers.put("resumeOffset", resumeOffset);
        }
        
        NettyMessage response = tcpClient.sendMessage(MessageType.UPLOAD_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage() != null ? 
                response.getErrorMessage() : "上传请求失败");
        }
        
        Map<String, Object> responseData = (Map<String, Object>) response.getBody();
        String sessionId = (String) responseData.get("sessionId");
        int serverUdpPort = ((Number) responseData.get("serverUdpPort")).intValue();
        int blockSize = ((Number) responseData.get("blockSize")).intValue();
        int windowSize = ((Number) responseData.get("windowSize")).intValue();
        long actualResumeOffset = ((Number) responseData.get("resumeOffset")).longValue();
        
        task.setServerTransferId(sessionId);
        task.setStatus(TransferStatus.TRANSFERRING);
        
        notifyProgress(task.getTransferId(), task.getFileName(), TransferType.UPLOAD,
            0, actualResumeOffset, TransferStatus.TRANSFERRING, null);
        
        UdpTransferClient.TransferSession udpSession = udpClient.createUploadSession(
            sessionId,
            file,
            serverUdpPort,
            blockSize,
            windowSize,
            actualResumeOffset,
            (tid, fname, type, progress, transferred, status, error) -> {
                task.setProgress(progress);
                task.setTransferredSize(transferred);
                task.setStatus(status);
                notifyProgress(task.getTransferId(), task.getFileName(), TransferType.UPLOAD,
                    progress, transferred, status, error);
                
                if (status == TransferStatus.COMPLETED || 
                    status == TransferStatus.FAILED || 
                    status == TransferStatus.CANCELLED) {
                    activeTransfers.remove(task.getTransferId());
                }
            }
        );
        
        task.setUdpSession(udpSession);
        udpClient.startUpload(udpSession);
    }

    public String downloadFile(FileMetadata metadata) throws Exception {
        return downloadFile(metadata, null);
    }

    public String downloadFile(FileMetadata metadata, File targetFile) throws Exception {
        String transferId = UUID.randomUUID().toString();
        
        if (targetFile == null) {
            targetFile = new File(config.getDownloadDirectory(), metadata.getFileName());
        }
        
        TransferTask task = new TransferTask(transferId, targetFile, TransferType.DOWNLOAD);
        task.setFileMetadata(metadata);
        activeTransfers.put(transferId, task);
        
        new Thread(() -> {
            try {
                executeDownload(task);
            } catch (Exception e) {
                task.setStatus(TransferStatus.FAILED);
                task.setErrorMessage(e.getMessage());
                notifyProgress(task.getTransferId(), task.getFileName(), TransferType.DOWNLOAD,
                    task.getProgress(), task.getTransferredSize(), TransferStatus.FAILED, e.getMessage());
            }
        }).start();
        
        return transferId;
    }

    @SuppressWarnings("unchecked")
    private void executeDownload(TransferTask task) throws Exception {
        File targetFile = task.getFile();
        FileMetadata metadata = task.getFileMetadata();
        String fileId = metadata.getFileId();
        String fileName = metadata.getFileName();
        long fileSize = metadata.getFileSize();
        
        long resumeOffset = 0;
        if (targetFile.exists()) {
            resumeOffset = targetFile.length();
        }
        
        Map<String, Object> headers = new HashMap<>();
        headers.put("fileId", fileId);
        if (resumeOffset > 0) {
            headers.put("resumeOffset", resumeOffset);
        }
        
        NettyMessage response = tcpClient.sendMessage(MessageType.DOWNLOAD_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage() != null ? 
                response.getErrorMessage() : "下载请求失败");
        }
        
        Map<String, Object> responseData = (Map<String, Object>) response.getBody();
        String sessionId = (String) responseData.get("sessionId");
        int serverUdpPort = ((Number) responseData.get("serverUdpPort")).intValue();
        int blockSize = ((Number) responseData.get("blockSize")).intValue();
        int windowSize = ((Number) responseData.get("windowSize")).intValue();
        long actualFileSize = ((Number) responseData.get("fileSize")).longValue();
        String actualFileName = (String) responseData.get("fileName");
        long actualResumeOffset = ((Number) responseData.get("resumeOffset")).longValue();
        
        task.setServerTransferId(sessionId);
        task.setTotalSize(actualFileSize);
        task.setStatus(TransferStatus.TRANSFERRING);
        
        notifyProgress(task.getTransferId(), actualFileName, TransferType.DOWNLOAD,
            0, actualResumeOffset, TransferStatus.TRANSFERRING, null);
        
        UdpTransferClient.TransferSession udpSession = udpClient.createDownloadSession(
            sessionId,
            actualFileName,
            actualFileSize,
            blockSize,
            windowSize,
            actualResumeOffset,
            targetFile,
            (tid, fname, type, progress, transferred, status, error) -> {
                task.setProgress(progress);
                task.setTransferredSize(transferred);
                task.setStatus(status);
                notifyProgress(task.getTransferId(), task.getFileName(), TransferType.DOWNLOAD,
                    progress, transferred, status, error);
                
                if (status == TransferStatus.COMPLETED || 
                    status == TransferStatus.FAILED || 
                    status == TransferStatus.CANCELLED) {
                    activeTransfers.remove(task.getTransferId());
                }
            }
        );
        
        task.setUdpSession(udpSession);
    }

    public void pauseTransfer(String transferId) {
        TransferTask task = activeTransfers.get(transferId);
        if (task != null && task.getStatus() == TransferStatus.TRANSFERRING) {
            udpClient.pauseSession(task.getServerTransferId());
            task.setStatus(TransferStatus.PAUSED);
            notifyProgress(transferId, task.getFileName(), task.getTransferType(),
                task.getProgress(), task.getTransferredSize(), TransferStatus.PAUSED, null);
        }
    }

    public void resumeTransfer(String transferId) {
        TransferTask task = activeTransfers.get(transferId);
        if (task != null && task.getStatus() == TransferStatus.PAUSED) {
            udpClient.resumeSession(task.getServerTransferId());
            task.setStatus(TransferStatus.TRANSFERRING);
            notifyProgress(transferId, task.getFileName(), task.getTransferType(),
                task.getProgress(), task.getTransferredSize(), TransferStatus.TRANSFERRING, null);
        }
    }

    public void cancelTransfer(String transferId) {
        TransferTask task = activeTransfers.remove(transferId);
        if (task != null) {
            udpClient.cancelSession(task.getServerTransferId());
            task.setStatus(TransferStatus.CANCELLED);
            notifyProgress(transferId, task.getFileName(), task.getTransferType(),
                task.getProgress(), task.getTransferredSize(), TransferStatus.CANCELLED, null);
        }
    }

    public TransferTask getTransferTask(String transferId) {
        return activeTransfers.get(transferId);
    }

    public List<TransferTask> getAllTransfers() {
        return new ArrayList<>(activeTransfers.values());
    }

    @FunctionalInterface
    public interface TransferProgressListener {
        void onProgress(String transferId, String fileName, TransferType type,
                        int progress, long transferredSize, TransferStatus status, String error);
    }

    public static class TransferTask {
        private final String transferId;
        private String serverTransferId;
        private final File file;
        private final String fileName;
        private final TransferType transferType;
        private FileMetadata fileMetadata;
        private long currentPosition;
        private long transferredSize;
        private long totalSize;
        private int progress;
        private TransferStatus status;
        private String errorMessage;
        private UdpTransferClient.TransferSession udpSession;

        public TransferTask(String transferId, File file, TransferType transferType) {
            this.transferId = transferId;
            this.file = file;
            this.fileName = file.getName();
            this.transferType = transferType;
            this.status = TransferStatus.PENDING;
            this.progress = 0;
            this.currentPosition = 0;
            this.transferredSize = 0;
            this.totalSize = file.exists() ? file.length() : 0;
        }

        public String getTransferId() {
            return transferId;
        }

        public String getServerTransferId() {
            return serverTransferId;
        }

        public void setServerTransferId(String serverTransferId) {
            this.serverTransferId = serverTransferId;
        }

        public File getFile() {
            return file;
        }

        public String getFileName() {
            return fileName;
        }

        public TransferType getTransferType() {
            return transferType;
        }

        public FileMetadata getFileMetadata() {
            return fileMetadata;
        }

        public void setFileMetadata(FileMetadata fileMetadata) {
            this.fileMetadata = fileMetadata;
        }

        public long getCurrentPosition() {
            return currentPosition;
        }

        public void setCurrentPosition(long currentPosition) {
            this.currentPosition = currentPosition;
        }

        public long getTransferredSize() {
            return transferredSize;
        }

        public void setTransferredSize(long transferredSize) {
            this.transferredSize = transferredSize;
        }

        public long getTotalSize() {
            return totalSize;
        }

        public void setTotalSize(long totalSize) {
            this.totalSize = totalSize;
        }

        public int getProgress() {
            return progress;
        }

        public void setProgress(int progress) {
            this.progress = progress;
        }

        public TransferStatus getStatus() {
            return status;
        }

        public void setStatus(TransferStatus status) {
            this.status = status;
        }

        public String getErrorMessage() {
            return errorMessage;
        }

        public void setErrorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
        }

        public UdpTransferClient.TransferSession getUdpSession() {
            return udpSession;
        }

        public void setUdpSession(UdpTransferClient.TransferSession udpSession) {
            this.udpSession = udpSession;
        }
    }
}
