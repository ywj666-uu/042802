package com.distributed.server.network;

import com.distributed.common.model.TransferStatus;
import com.distributed.common.model.TransferType;

import java.io.RandomAccessFile;
import java.util.HashSet;
import java.util.Set;

public class UdpTransferSession {
    private String sessionId;
    private String fileId;
    private String fileName;
    private String userId;
    private TransferType transferType;
    private long totalSize;
    private long transferredSize;
    private TransferStatus status;
    private int blockSize;
    private int totalBlocks;
    
    private String tempFilePath;
    private String sourceFilePath;
    
    private final Set<Integer> receivedBlocks = new HashSet<>();
    private final Set<Integer> ackedBlocks = new HashSet<>();
    private final Set<Integer> pendingBlocks = new HashSet<>();
    
    private RandomAccessFile raf;

    public UdpTransferSession() {
        this.status = TransferStatus.PENDING;
        this.blockSize = 65536;
    }

    public int getProgress() {
        if (totalSize <= 0) return 0;
        return (int) ((transferredSize * 100) / totalSize);
    }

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

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public TransferType getTransferType() {
        return transferType;
    }

    public void setTransferType(TransferType transferType) {
        this.transferType = transferType;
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

    public String getTempFilePath() {
        return tempFilePath;
    }

    public void setTempFilePath(String tempFilePath) {
        this.tempFilePath = tempFilePath;
    }

    public String getSourceFilePath() {
        return sourceFilePath;
    }

    public void setSourceFilePath(String sourceFilePath) {
        this.sourceFilePath = sourceFilePath;
    }

    public Set<Integer> getReceivedBlocks() {
        return receivedBlocks;
    }

    public void setReceivedBlocks(Set<Integer> blocks) {
        receivedBlocks.clear();
        if (blocks != null) {
            receivedBlocks.addAll(blocks);
        }
    }

    public Set<Integer> getAckedBlocks() {
        return ackedBlocks;
    }

    public Set<Integer> getPendingBlocks() {
        return pendingBlocks;
    }

    public RandomAccessFile getRaf() {
        return raf;
    }

    public void setRaf(RandomAccessFile raf) {
        this.raf = raf;
    }
}
