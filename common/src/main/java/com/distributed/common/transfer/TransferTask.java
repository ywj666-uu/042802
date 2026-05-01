package com.distributed.common.transfer;

import java.io.Serializable;
import java.util.BitSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class TransferTask implements Serializable {
    private static final long serialVersionUID = 1L;
    
    public static final int DEFAULT_BLOCK_SIZE = 65536;
    public static final int DEFAULT_WINDOW_SIZE = 64;
    public static final int DEFAULT_MAX_RETRIES = 5;
    public static final int DEFAULT_TIMEOUT_MS = 5000;
    
    private final String transferId;
    private final String fileId;
    private final String fileName;
    private final long totalSize;
    private final int blockSize;
    private final int totalBlocks;
    private final TransferType transferType;
    
    private volatile TransferStatus status;
    private final AtomicLong transferredSize = new AtomicLong(0);
    private final AtomicInteger progress = new AtomicInteger(0);
    
    private final AtomicInteger lastAckedBlock = new AtomicInteger(-1);
    private final AtomicInteger windowSize = new AtomicInteger(DEFAULT_WINDOW_SIZE);
    
    private transient BitSet receivedBlocks;
    private transient ConcurrentHashMap<Integer, Long> blockSendTimes;
    private transient ConcurrentHashMap<Integer, Integer> blockRetryCounts;
    private transient ConcurrentHashMap<Integer, Integer> pendingAcks;
    
    private final long createTime;
    private volatile long lastUpdateTime;
    private volatile long lastHeartbeatTime;
    private volatile long pauseTime;
    
    private String errorMessage;
    private volatile int maxRetries = DEFAULT_MAX_RETRIES;
    private volatile int timeoutMs = DEFAULT_TIMEOUT_MS;
    
    private String sourceFilePath;
    private String destFilePath;
    private String tempFilePath;
    
    private String userId;
    private String peerId;
    private String peerAddress;
    
    private transient Object lock = new Object();

    public TransferTask(String transferId, String fileId, String fileName, 
                        long totalSize, int blockSize, TransferType transferType) {
        this.transferId = transferId;
        this.fileId = fileId;
        this.fileName = fileName;
        this.totalSize = totalSize;
        this.blockSize = blockSize > 0 ? blockSize : DEFAULT_BLOCK_SIZE;
        this.transferType = transferType;
        this.totalBlocks = (int) Math.ceil((double) totalSize / this.blockSize);
        
        this.status = TransferStatus.PENDING;
        this.createTime = System.currentTimeMillis();
        this.lastUpdateTime = this.createTime;
        this.lastHeartbeatTime = this.createTime;
        
        initializeBitSets();
    }

    private void initializeBitSets() {
        this.receivedBlocks = new BitSet(totalBlocks);
        this.blockSendTimes = new ConcurrentHashMap<>();
        this.blockRetryCounts = new ConcurrentHashMap<>();
        this.pendingAcks = new ConcurrentHashMap<>();
    }

    private Object readResolve() {
        initializeBitSets();
        this.lock = new Object();
        return this;
    }

    public void markBlockReceived(int blockNumber) {
        synchronized (lock) {
            if (!receivedBlocks.get(blockNumber)) {
                receivedBlocks.set(blockNumber);
                transferredSize.addAndGet(calculateBlockSize(blockNumber));
                updateProgress();
                lastUpdateTime = System.currentTimeMillis();
            }
        }
    }

    public boolean isBlockReceived(int blockNumber) {
        synchronized (lock) {
            return receivedBlocks.get(blockNumber);
        }
    }

    public void markBlockAcked(int blockNumber) {
        if (blockNumber > lastAckedBlock.get()) {
            lastAckedBlock.getAndUpdate(current -> Math.max(current, blockNumber));
        }
        pendingAcks.remove(blockNumber);
        lastUpdateTime = System.currentTimeMillis();
    }

    public void markBlockSent(int blockNumber) {
        blockSendTimes.put(blockNumber, System.currentTimeMillis());
        pendingAcks.put(blockNumber, 0);
        lastUpdateTime = System.currentTimeMillis();
    }

    public boolean isBlockAcked(int blockNumber) {
        return blockNumber <= lastAckedBlock.get();
    }

    public boolean isBlockPending(int blockNumber) {
        return pendingAcks.containsKey(blockNumber);
    }

    public int getRetryCount(int blockNumber) {
        return blockRetryCounts.getOrDefault(blockNumber, 0);
    }

    public void incrementRetryCount(int blockNumber) {
        blockRetryCounts.merge(blockNumber, 1, Integer::sum);
    }

    public boolean canRetry(int blockNumber) {
        return getRetryCount(blockNumber) < maxRetries;
    }

    public long getBlockSendTime(int blockNumber) {
        return blockSendTimes.getOrDefault(blockNumber, 0L);
    }

    public boolean isBlockTimeout(int blockNumber) {
        long sendTime = getBlockSendTime(blockNumber);
        if (sendTime == 0) return false;
        return System.currentTimeMillis() - sendTime > timeoutMs;
    }

    public int getReceivedBlockCount() {
        synchronized (lock) {
            return receivedBlocks.cardinality();
        }
    }

    public int getPendingAckCount() {
        return pendingAcks.size();
    }

    public java.util.Set<Integer> getTimeoutBlocks() {
        java.util.Set<Integer> timeoutBlocks = new java.util.HashSet<>();
        for (java.util.Map.Entry<Integer, Long> entry : blockSendTimes.entrySet()) {
            if (!isBlockAcked(entry.getKey()) && 
                System.currentTimeMillis() - entry.getValue() > timeoutMs) {
                timeoutBlocks.add(entry.getKey());
            }
        }
        return timeoutBlocks;
    }

    public java.util.Set<Integer> getMissingBlocks() {
        java.util.Set<Integer> missing = new java.util.HashSet<>();
        synchronized (lock) {
            for (int i = 0; i < totalBlocks; i++) {
                if (!receivedBlocks.get(i)) {
                    missing.add(i);
                }
            }
        }
        return missing;
    }

    public int getNextBlockToSend() {
        int next = lastAckedBlock.get() + 1;
        while (next < totalBlocks && pendingAcks.containsKey(next)) {
            next++;
        }
        return next < totalBlocks ? next : -1;
    }

    public boolean canSendMore() {
        return getPendingAckCount() < windowSize.get();
    }

    public void updateHeartbeat() {
        this.lastHeartbeatTime = System.currentTimeMillis();
    }

    public boolean isConnectionAlive(int timeoutMs) {
        return System.currentTimeMillis() - lastHeartbeatTime < timeoutMs;
    }

    public int getNextMissingBlockFrom(int start) {
        synchronized (lock) {
            for (int i = start; i < totalBlocks; i++) {
                if (!receivedBlocks.get(i)) {
                    return i;
                }
            }
            return -1;
        }
    }

    private int calculateBlockSize(int blockNumber) {
        long offset = (long) blockNumber * blockSize;
        if (offset + blockSize <= totalSize) {
            return blockSize;
        }
        return (int) (totalSize - offset);
    }

    private void updateProgress() {
        if (totalSize > 0) {
            progress.set((int) ((transferredSize.get() * 100L) / totalSize));
        }
    }

    public boolean isComplete() {
        if (transferType == TransferType.DOWNLOAD) {
            return getReceivedBlockCount() >= totalBlocks;
        } else {
            return lastAckedBlock.get() >= totalBlocks - 1;
        }
    }

    public long getEstimatedRemainingTime() {
        double speed = getTransferSpeed();
        if (speed <= 0) return -1;
        long remaining = totalSize - transferredSize.get();
        return (long) (remaining / speed);
    }

    public double getTransferSpeed() {
        long elapsed = lastUpdateTime - createTime;
        if (elapsed <= 0) return 0;
        return (transferredSize.get() * 1000.0) / elapsed;
    }

    public String getFormattedSpeed() {
        double speed = getTransferSpeed();
        if (speed < 1024) {
            return String.format("%.2f B/s", speed);
        } else if (speed < 1024 * 1024) {
            return String.format("%.2f KB/s", speed / 1024);
        } else {
            return String.format("%.2f MB/s", speed / (1024 * 1024));
        }
    }

    public void pause() {
        if (status == TransferStatus.TRANSFERRING) {
            this.status = TransferStatus.PAUSED;
            this.pauseTime = System.currentTimeMillis();
        }
    }

    public void resume() {
        if (status == TransferStatus.PAUSED) {
            this.status = TransferStatus.TRANSFERRING;
            this.lastUpdateTime = System.currentTimeMillis();
        }
    }

    public void cancel() {
        this.status = TransferStatus.CANCELLED;
    }

    public void fail(String errorMessage) {
        this.status = TransferStatus.FAILED;
        this.errorMessage = errorMessage;
    }

    public void complete() {
        this.status = TransferStatus.COMPLETED;
        this.transferredSize.set(totalSize);
        this.progress.set(100);
    }

    public String getTransferId() {
        return transferId;
    }

    public String getFileId() {
        return fileId;
    }

    public String getFileName() {
        return fileName;
    }

    public long getTotalSize() {
        return totalSize;
    }

    public int getBlockSize() {
        return blockSize;
    }

    public int getTotalBlocks() {
        return totalBlocks;
    }

    public TransferType getTransferType() {
        return transferType;
    }

    public TransferStatus getStatus() {
        return status;
    }

    public void setStatus(TransferStatus status) {
        this.status = status;
    }

    public long getTransferredSize() {
        return transferredSize.get();
    }

    public void setTransferredSize(long size) {
        this.transferredSize.set(size);
        updateProgress();
    }

    public int getProgress() {
        return progress.get();
    }

    public int getLastAckedBlock() {
        return lastAckedBlock.get();
    }

    public int getWindowSize() {
        return windowSize.get();
    }

    public void setWindowSize(int windowSize) {
        this.windowSize.set(windowSize);
    }

    public long getCreateTime() {
        return createTime;
    }

    public long getLastUpdateTime() {
        return lastUpdateTime;
    }

    public void setLastUpdateTime(long time) {
        this.lastUpdateTime = time;
    }

    public long getLastHeartbeatTime() {
        return lastHeartbeatTime;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public int getTimeoutMs() {
        return timeoutMs;
    }

    public void setTimeoutMs(int timeoutMs) {
        this.timeoutMs = timeoutMs;
    }

    public String getSourceFilePath() {
        return sourceFilePath;
    }

    public void setSourceFilePath(String sourceFilePath) {
        this.sourceFilePath = sourceFilePath;
    }

    public String getDestFilePath() {
        return destFilePath;
    }

    public void setDestFilePath(String destFilePath) {
        this.destFilePath = destFilePath;
    }

    public String getTempFilePath() {
        return tempFilePath;
    }

    public void setTempFilePath(String tempFilePath) {
        this.tempFilePath = tempFilePath;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getPeerId() {
        return peerId;
    }

    public void setPeerId(String peerId) {
        this.peerId = peerId;
    }

    public String getPeerAddress() {
        return peerAddress;
    }

    public void setPeerAddress(String peerAddress) {
        this.peerAddress = peerAddress;
    }

    public enum TransferType {
        UPLOAD("上传"),
        DOWNLOAD("下载");

        private final String description;

        TransferType(String description) {
            this.description = description;
        }

        public String getDescription() {
            return description;
        }
    }

    public enum TransferStatus {
        PENDING("等待中"),
        TRANSFERRING("传输中"),
        PAUSED("已暂停"),
        COMPLETED("已完成"),
        FAILED("失败"),
        CANCELLED("已取消"),
        TIMEOUT("超时");

        private final String description;

        TransferStatus(String description) {
            this.description = description;
        }

        public String getDescription() {
            return description;
        }
    }
}
