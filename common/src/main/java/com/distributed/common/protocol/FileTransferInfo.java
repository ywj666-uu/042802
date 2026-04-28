package com.distributed.common.protocol;

import java.io.Serializable;

public class FileTransferInfo implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String fileId;
    private String fileName;
    private long fileSize;
    private long startPosition;
    private String checksum;
    private boolean isResuming;

    public FileTransferInfo() {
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

    public long getFileSize() {
        return fileSize;
    }

    public void setFileSize(long fileSize) {
        this.fileSize = fileSize;
    }

    public long getStartPosition() {
        return startPosition;
    }

    public void setStartPosition(long startPosition) {
        this.startPosition = startPosition;
        this.isResuming = startPosition > 0;
    }

    public String getChecksum() {
        return checksum;
    }

    public void setChecksum(String checksum) {
        this.checksum = checksum;
    }

    public boolean isResuming() {
        return isResuming;
    }

    public void setResuming(boolean resuming) {
        isResuming = resuming;
    }
}
