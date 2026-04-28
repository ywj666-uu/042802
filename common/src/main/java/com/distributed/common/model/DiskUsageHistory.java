package com.distributed.common.model;

import java.io.Serializable;

public class DiskUsageHistory implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String historyId;
    private String userId;
    private long usedSpace;
    private long quotaLimit;
    private long timestamp;
    private String operationType;
    private long changeAmount;
    private String fileId;
    private String fileName;

    public DiskUsageHistory() {
        this.timestamp = System.currentTimeMillis();
    }

    public DiskUsageHistory(String userId, long usedSpace, long quotaLimit) {
        this.userId = userId;
        this.usedSpace = usedSpace;
        this.quotaLimit = quotaLimit;
        this.timestamp = System.currentTimeMillis();
    }

    public String getHistoryId() {
        return historyId;
    }

    public void setHistoryId(String historyId) {
        this.historyId = historyId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public long getUsedSpace() {
        return usedSpace;
    }

    public void setUsedSpace(long usedSpace) {
        this.usedSpace = usedSpace;
    }

    public long getQuotaLimit() {
        return quotaLimit;
    }

    public void setQuotaLimit(long quotaLimit) {
        this.quotaLimit = quotaLimit;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public String getOperationType() {
        return operationType;
    }

    public void setOperationType(String operationType) {
        this.operationType = operationType;
    }

    public long getChangeAmount() {
        return changeAmount;
    }

    public void setChangeAmount(long changeAmount) {
        this.changeAmount = changeAmount;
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

    public double getUsagePercentage() {
        if (quotaLimit <= 0) {
            return 0;
        }
        return (double) usedSpace / quotaLimit * 100;
    }
}
