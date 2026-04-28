package com.distributed.common.model;

import java.io.Serializable;

public class FileTransferProgress implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String transferId;
    private String fileId;
    private String fileName;
    private long totalSize;
    private long transferredSize;
    private TransferType transferType;
    private TransferStatus status;
    private int progress;
    private long startTime;
    private long lastUpdateTime;
    private String errorMessage;

    public FileTransferProgress() {
        this.startTime = System.currentTimeMillis();
        this.lastUpdateTime = System.currentTimeMillis();
        this.status = TransferStatus.PENDING;
        this.progress = 0;
        this.transferredSize = 0;
    }

    public String getTransferId() {
        return transferId;
    }

    public void setTransferId(String transferId) {
        this.transferId = transferId;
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

    public long getTotalSize() {
        return totalSize;
    }

    public void setTotalSize(long totalSize) {
        this.totalSize = totalSize;
    }

    public long getTransferredSize() {
        return transferredSize;
    }

    public void setTransferredSize(long transferredSize) {
        this.transferredSize = transferredSize;
        if (totalSize > 0) {
            this.progress = (int) ((transferredSize * 100) / totalSize);
        }
        this.lastUpdateTime = System.currentTimeMillis();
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

    public int getProgress() {
        return progress;
    }

    public void setProgress(int progress) {
        this.progress = progress;
    }

    public long getStartTime() {
        return startTime;
    }

    public void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    public long getLastUpdateTime() {
        return lastUpdateTime;
    }

    public void setLastUpdateTime(long lastUpdateTime) {
        this.lastUpdateTime = lastUpdateTime;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public double getTransferSpeed() {
        long elapsedTime = lastUpdateTime - startTime;
        if (elapsedTime <= 0) {
            return 0;
        }
        return (transferredSize * 1000.0) / elapsedTime;
    }

    public String getFormattedTransferSpeed() {
        double speed = getTransferSpeed();
        if (speed < 1024) {
            return String.format("%.2f B/s", speed);
        } else if (speed < 1024 * 1024) {
            return String.format("%.2f KB/s", speed / 1024.0);
        } else {
            return String.format("%.2f MB/s", speed / (1024.0 * 1024.0));
        }
    }

    public long getRemainingTime() {
        double speed = getTransferSpeed();
        if (speed <= 0) {
            return -1;
        }
        long remainingSize = totalSize - transferredSize;
        return (long) (remainingSize / speed);
    }
}
