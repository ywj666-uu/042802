package com.distributed.client.service;

import com.distributed.client.config.ClientConfig;
import com.distributed.client.network.TcpClient;
import com.distributed.common.model.FileMetadata;
import com.distributed.common.model.TransferStatus;
import com.distributed.common.model.TransferType;
import com.distributed.common.protocol.FileTransferInfo;
import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.ProtocolMessage;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class FileTransferManager {
    private final TcpClient tcpClient;
    private final ClientConfig config;
    private final int bufferSize;
    
    private final Map<String, TransferTask> activeTransfers = new ConcurrentHashMap<>();
    private final List<TransferProgressListener> progressListeners = new ArrayList<>();

    public FileTransferManager(TcpClient tcpClient, ClientConfig config) {
        this.tcpClient = tcpClient;
        this.config = config;
        this.bufferSize = config.getBufferSize();
        
        createDirectories();
    }

    private void createDirectories() {
        new File(config.getDownloadDirectory()).mkdirs();
        new File(config.getUploadDirectory()).mkdirs();
    }

    public void addProgressListener(TransferProgressListener listener) {
        progressListeners.add(listener);
    }

    public void removeProgressListener(TransferProgressListener listener) {
        progressListeners.remove(listener);
    }

    private void notifyProgress(String transferId, String fileName, TransferType type, 
                                 int progress, long transferredSize, TransferStatus status, String error) {
        for (TransferProgressListener listener : progressListeners) {
            listener.onProgress(transferId, fileName, type, progress, transferredSize, status, error);
        }
    }

    public String uploadFile(File file) throws Exception {
        if (!file.exists() || !file.isFile()) {
            throw new FileNotFoundException("文件不存在: " + file.getAbsolutePath());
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

    private void executeUpload(TransferTask task) throws Exception {
        File file = task.getFile();
        String fileName = file.getName();
        long fileSize = file.length();

        long resumePosition = 0;
        File tempFile = findResumeFile(fileName);
        if (tempFile != null && tempFile.exists()) {
            resumePosition = tempFile.length();
        }

        Map<String, Object> params = new HashMap<>();
        params.put("fileName", fileName);
        params.put("fileSize", fileSize);
        
        if (resumePosition > 0) {
            FileTransferInfo transferInfo = new FileTransferInfo();
            transferInfo.setStartPosition(resumePosition);
            transferInfo.setResuming(true);
            params.put("transferInfo", transferInfo);
        }

        ProtocolMessage response = tcpClient.sendMessage(
            resumePosition > 0 ? MessageType.UPLOAD_RESUME_REQUEST : MessageType.UPLOAD_REQUEST,
            params, null
        );

        if (!response.isSuccess()) {
            throw new IOException(response.getErrorMessage());
        }

        String serverTransferId = (String) response.getParameters().get("transferId");
        task.setServerTransferId(serverTransferId);

        long startPosition = (Long) response.getParameters().getOrDefault("startPosition", 0L);
        task.setCurrentPosition(startPosition);

        task.setStatus(TransferStatus.TRANSFERRING);
        notifyProgress(task.getTransferId(), task.getFileName(), TransferType.UPLOAD,
            task.getProgress(), task.getTransferredSize(), TransferStatus.TRANSFERRING, null);

        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            raf.seek(startPosition);

            byte[] buffer = new byte[bufferSize];
            int bytesRead;

            while ((bytesRead = raf.read(buffer)) != -1) {
                if (task.getStatus() == TransferStatus.PAUSED) {
                    synchronized (task) {
                        task.wait();
                    }
                }

                if (task.getStatus() == TransferStatus.CANCELLED) {
                    return;
                }

                byte[] dataToSend;
                if (bytesRead < bufferSize) {
                    dataToSend = new byte[bytesRead];
                    System.arraycopy(buffer, 0, dataToSend, 0, bytesRead);
                } else {
                    dataToSend = buffer;
                }

                Map<String, Object> dataParams = new HashMap<>();
                dataParams.put("transferId", serverTransferId);
                dataParams.put("offset", task.getCurrentPosition());
                dataParams.put("data", dataToSend);

                ProtocolMessage dataResponse = tcpClient.sendMessage(
                    MessageType.UPLOAD_DATA, dataParams, null
                );

                if (!dataResponse.isSuccess()) {
                    throw new IOException(dataResponse.getErrorMessage());
                }

                task.setCurrentPosition(task.getCurrentPosition() + bytesRead);
                task.setTransferredSize(task.getCurrentPosition());

                int progress = (int) ((task.getCurrentPosition() * 100) / fileSize);
                task.setProgress(progress);

                notifyProgress(task.getTransferId(), task.getFileName(), TransferType.UPLOAD,
                    progress, task.getTransferredSize(), TransferStatus.TRANSFERRING, null);
            }
        }

        Map<String, Object> completeParams = new HashMap<>();
        completeParams.put("transferId", serverTransferId);

        ProtocolMessage completeResponse = tcpClient.sendMessage(
            MessageType.UPLOAD_COMPLETE, completeParams, null
        );

        if (!completeResponse.isSuccess()) {
            throw new IOException(completeResponse.getErrorMessage());
        }

        FileMetadata metadata = (FileMetadata) completeResponse.getData();
        task.setFileMetadata(metadata);
        task.setStatus(TransferStatus.COMPLETED);
        task.setProgress(100);

        notifyProgress(task.getTransferId(), task.getFileName(), TransferType.UPLOAD,
            100, fileSize, TransferStatus.COMPLETED, null);

        activeTransfers.remove(task.getTransferId());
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

    private void executeDownload(TransferTask task) throws Exception {
        File targetFile = task.getFile();
        FileMetadata metadata = task.getFileMetadata();
        String fileName = metadata.getFileName();
        long fileSize = metadata.getFileSize();

        long resumePosition = 0;
        if (targetFile.exists()) {
            resumePosition = targetFile.length();
        }

        Map<String, Object> params = new HashMap<>();
        params.put("fileId", metadata.getFileId());
        
        if (resumePosition > 0) {
            params.put("resumePosition", resumePosition);
        }

        ProtocolMessage response = tcpClient.sendMessage(
            resumePosition > 0 ? MessageType.DOWNLOAD_RESUME_REQUEST : MessageType.DOWNLOAD_REQUEST,
            params, null
        );

        if (!response.isSuccess()) {
            throw new IOException(response.getErrorMessage());
        }

        String serverTransferId = (String) response.getParameters().get("transferId");
        task.setServerTransferId(serverTransferId);
        
        long startPosition = (Long) response.getParameters().getOrDefault("resumePosition", 0L);
        task.setCurrentPosition(startPosition);
        task.setTotalSize(fileSize);

        task.setStatus(TransferStatus.TRANSFERRING);
        notifyProgress(task.getTransferId(), task.getFileName(), TransferType.DOWNLOAD,
            task.getProgress(), task.getTransferredSize(), TransferStatus.TRANSFERRING, null);

        try (RandomAccessFile raf = new RandomAccessFile(targetFile, "rw")) {
            raf.seek(startPosition);

            while (task.getCurrentPosition() < fileSize) {
                if (task.getStatus() == TransferStatus.PAUSED) {
                    synchronized (task) {
                        task.wait();
                    }
                }

                if (task.getStatus() == TransferStatus.CANCELLED) {
                    return;
                }

                Map<String, Object> dataParams = new HashMap<>();
                dataParams.put("transferId", serverTransferId);
                dataParams.put("bufferSize", bufferSize);

                ProtocolMessage dataResponse = tcpClient.sendMessage(
                    MessageType.DOWNLOAD_DATA, dataParams, null
                );

                if (!dataResponse.isSuccess()) {
                    throw new IOException(dataResponse.getErrorMessage());
                }

                byte[] data = (byte[]) dataResponse.getParameters().get("data");
                if (data != null && data.length > 0) {
                    raf.write(data);
                    task.setCurrentPosition(task.getCurrentPosition() + data.length);
                    task.setTransferredSize(task.getCurrentPosition());

                    int progress = (int) ((task.getCurrentPosition() * 100) / fileSize);
                    task.setProgress(progress);

                    notifyProgress(task.getTransferId(), task.getFileName(), TransferType.DOWNLOAD,
                        progress, task.getTransferredSize(), TransferStatus.TRANSFERRING, null);
                }

                Boolean isLastChunk = (Boolean) dataResponse.getParameters().get("isLastChunk");
                if (isLastChunk != null && isLastChunk) {
                    break;
                }
            }
        }

        Map<String, Object> completeParams = new HashMap<>();
        completeParams.put("transferId", serverTransferId);

        tcpClient.sendMessage(MessageType.DOWNLOAD_COMPLETE, completeParams, null);

        task.setStatus(TransferStatus.COMPLETED);
        task.setProgress(100);

        notifyProgress(task.getTransferId(), task.getFileName(), TransferType.DOWNLOAD,
            100, fileSize, TransferStatus.COMPLETED, null);

        activeTransfers.remove(task.getTransferId());
    }

    public void pauseTransfer(String transferId) {
        TransferTask task = activeTransfers.get(transferId);
        if (task != null && task.getStatus() == TransferStatus.TRANSFERRING) {
            task.setStatus(TransferStatus.PAUSED);
            notifyProgress(transferId, task.getFileName(), task.getTransferType(),
                task.getProgress(), task.getTransferredSize(), TransferStatus.PAUSED, null);
        }
    }

    public void resumeTransfer(String transferId) {
        TransferTask task = activeTransfers.get(transferId);
        if (task != null && task.getStatus() == TransferStatus.PAUSED) {
            task.setStatus(TransferStatus.TRANSFERRING);
            synchronized (task) {
                task.notify();
            }
            notifyProgress(transferId, task.getFileName(), task.getTransferType(),
                task.getProgress(), task.getTransferredSize(), TransferStatus.TRANSFERRING, null);
        }
    }

    public void cancelTransfer(String transferId) {
        TransferTask task = activeTransfers.remove(transferId);
        if (task != null) {
            task.setStatus(TransferStatus.CANCELLED);
            
            if (task.getStatus() == TransferStatus.PAUSED) {
                synchronized (task) {
                    task.notify();
                }
            }
            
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

    private File findResumeFile(String fileName) {
        File downloadDir = new File(config.getDownloadDirectory());
        File[] files = downloadDir.listFiles((dir, name) -> name.equals(fileName));
        if (files != null && files.length > 0) {
            return files[0];
        }
        return null;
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
    }
}
