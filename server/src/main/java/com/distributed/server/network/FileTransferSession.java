package com.distributed.server.network;

import com.distributed.common.model.TransferStatus;
import com.distributed.common.model.TransferType;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

public class FileTransferSession {
    private final String transferId;
    private final String fileName;
    private final long totalSize;
    private final TransferType transferType;
    private final String userId;
    private long currentPosition;
    private TransferStatus status;
    private String errorMessage;
    
    private File tempFile;
    private File sourceFile;
    private RandomAccessFile raf;
    private final String tempDir;

    public FileTransferSession(String transferId, String fileName, long totalSize, 
                                TransferType transferType, String userId) {
        this(transferId, fileName, totalSize, transferType, userId, null);
    }

    public FileTransferSession(String transferId, String fileName, long totalSize, 
                                TransferType transferType, String userId, File sourceFile) {
        this.transferId = transferId;
        this.fileName = fileName;
        this.totalSize = totalSize;
        this.transferType = transferType;
        this.userId = userId;
        this.currentPosition = 0;
        this.status = TransferStatus.TRANSFERRING;
        this.sourceFile = sourceFile;
        this.tempDir = System.getProperty("java.io.tmpdir") + File.separator + "file_transfer";
        
        createTempDir();
        initFiles();
    }

    private void createTempDir() {
        File dir = new File(tempDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
    }

    private void initFiles() {
        try {
            if (transferType == TransferType.UPLOAD) {
                String tempFileName = userId + "_" + transferId + "_" + fileName;
                tempFile = new File(tempDir, tempFileName);
                if (!tempFile.exists()) {
                    tempFile.createNewFile();
                }
                raf = new RandomAccessFile(tempFile, "rw");
            } else {
                if (sourceFile != null && sourceFile.exists()) {
                    raf = new RandomAccessFile(sourceFile, "r");
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("初始化文件传输会话失败: " + e.getMessage(), e);
        }
    }

    public synchronized void writeData(byte[] data, int offset) throws IOException {
        if (raf == null || transferType != TransferType.UPLOAD) {
            throw new IOException("无效的写入操作");
        }
        
        raf.seek(currentPosition);
        raf.write(data, 0, data.length);
        currentPosition += data.length;
    }

    public synchronized byte[] readData(int bufferSize) throws IOException {
        if (raf == null || transferType != TransferType.DOWNLOAD) {
            throw new IOException("无效的读取操作");
        }
        
        raf.seek(currentPosition);
        
        long remaining = totalSize - currentPosition;
        int actualSize = (int) Math.min(bufferSize, remaining);
        
        byte[] buffer = new byte[actualSize];
        int bytesRead = raf.read(buffer);
        
        if (bytesRead > 0) {
            currentPosition += bytesRead;
            if (bytesRead < buffer.length) {
                byte[] result = new byte[bytesRead];
                System.arraycopy(buffer, 0, result, 0, bytesRead);
                return result;
            }
            return buffer;
        }
        
        return new byte[0];
    }

    public boolean isComplete() {
        return currentPosition >= totalSize;
    }

    public void cleanup() {
        try {
            if (raf != null) {
                raf.close();
                raf = null;
            }
            if (transferType == TransferType.UPLOAD && tempFile != null && status != TransferStatus.COMPLETED) {
                tempFile.delete();
            }
        } catch (IOException e) {
            System.err.println("清理传输会话失败: " + e.getMessage());
        }
    }

    public static File findTempFile(String fileName, String userId) {
        String tempDir = System.getProperty("java.io.tmpdir") + File.separator + "file_transfer";
        File dir = new File(tempDir);
        
        if (!dir.exists()) {
            return null;
        }
        
        File[] files = dir.listFiles((d, name) -> 
            name.startsWith(userId + "_") && name.endsWith("_" + fileName)
        );
        
        if (files != null && files.length > 0) {
            return files[0];
        }
        
        return null;
    }

    public String getTransferId() {
        return transferId;
    }

    public String getFileName() {
        return fileName;
    }

    public long getTotalSize() {
        return totalSize;
    }

    public TransferType getTransferType() {
        return transferType;
    }

    public String getUserId() {
        return userId;
    }

    public long getCurrentPosition() {
        return currentPosition;
    }

    public void setCurrentPosition(long currentPosition) {
        this.currentPosition = currentPosition;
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

    public File getTempFile() {
        return tempFile;
    }

    public File getSourceFile() {
        return sourceFile;
    }
}
