package com.distributed.server.network;

import com.distributed.common.model.TransferStatus;
import com.distributed.common.model.TransferType;

import java.io.RandomAccessFile;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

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
    
    private final Set<Integer> receivedBlocks = ConcurrentHashMap.newKeySet();
    private final Set<Integer> ackedBlocks = ConcurrentHashMap.newKeySet();
    private final Set<Integer> pendingBlocks = ConcurrentHashMap.newKeySet();
    
    private final ConcurrentHashMap<Integer, Integer> retryCounts = new ConcurrentHashMap<>();
    private final AtomicInteger checksumErrors = new AtomicInteger(0);
    private final AtomicInteger nackCount = new AtomicInteger(0);
    private final AtomicInteger consecutiveTimeouts = new AtomicInteger(0);
    private final AtomicInteger retransmissionCount = new AtomicInteger(0);
    
    private int maxRetries = 5;
    
    private RandomAccessFile raf;

    public UdpTransferSession() {
        this.status = TransferStatus.PENDING;
        this.blockSize = 65536;
    }

    public int getProgress() {
        if (totalSize <= 0) return 0;
        return (int) ((transferredSize * 100) / totalSize);
    }
    
    public void markBlockReceived(int blockNumber) {
        if (receivedBlocks.add(blockNumber)) {
            transferredSize += blockSize;
        }
    }
    
    public void markBlockAcked(int blockNumber) {
        ackedBlocks.add(blockNumber);
        pendingBlocks.remove(blockNumber);
    }
    
    public void markBlockForRetransmission(int blockNumber) {
        ackedBlocks.remove(blockNumber);
    }
    
    public boolean isBlockReceived(int blockNumber) {
        return receivedBlocks.contains(blockNumber);
    }
    
    public boolean isBlockAcked(int blockNumber) {
        return ackedBlocks.contains(blockNumber);
    }
    
    public void addPendingBlock(int blockNumber) {
        pendingBlocks.add(blockNumber);
    }
    
    public int getPendingBlocksCount() {
        return pendingBlocks.size();
    }
    
    public int getAckedBlocksCount() {
        return ackedBlocks.size();
    }
    
    public int getReceivedCount() {
        return receivedBlocks.size();
    }
    
    public boolean canRetry(int blockNumber) {
        int currentRetries = retryCounts.getOrDefault(blockNumber, 0);
        return currentRetries < maxRetries;
    }
    
    public int getRetryCount(int blockNumber) {
        return retryCounts.getOrDefault(blockNumber, 0);
    }
    
    public void incrementRetryCount(int blockNumber) {
        retryCounts.merge(blockNumber, 1, Integer::sum);
    }
    
    public void incrementChecksumErrors() {
        checksumErrors.incrementAndGet();
    }
    
    public int getChecksumErrors() {
        return checksumErrors.get();
    }
    
    public void incrementNackCount() {
        nackCount.incrementAndGet();
    }
    
    public int getNackCount() {
        return nackCount.get();
    }
    
    public void incrementConsecutiveTimeouts() {
        consecutiveTimeouts.incrementAndGet();
    }
    
    public void resetConsecutiveTimeouts() {
        consecutiveTimeouts.set(0);
    }
    
    public int getConsecutiveTimeouts() {
        return consecutiveTimeouts.get();
    }
    
    public void incrementRetransmissionCount() {
        retransmissionCount.incrementAndGet();
    }
    
    public int getRetransmissionCount() {
        return retransmissionCount.get();
    }
    
    public boolean isTransferComplete() {
        if (transferType == TransferType.UPLOAD) {
            return receivedBlocks.size() >= totalBlocks;
        } else {
            return ackedBlocks.size() >= totalBlocks;
        }
    }
    
    public Set<Integer> getMissingBlocks() {
        Set<Integer> missing = new HashSet<>();
        Set<Integer> target = (transferType == TransferType.UPLOAD) ? receivedBlocks : ackedBlocks;
        for (int i = 0; i < totalBlocks; i++) {
            if (!target.contains(i)) {
                missing.add(i);
            }
        }
        return missing;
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

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }
}
