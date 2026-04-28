package com.distributed.common.model;

import java.io.Serializable;

public class DiskQuota implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String quotaId;
    private String userId;
    private long totalQuota;
    private long usedSpace;

    public DiskQuota() {
    }

    public DiskQuota(String quotaId, String userId, long totalQuota, long usedSpace) {
        this.quotaId = quotaId;
        this.userId = userId;
        this.totalQuota = totalQuota;
        this.usedSpace = usedSpace;
    }

    public String getQuotaId() {
        return quotaId;
    }

    public void setQuotaId(String quotaId) {
        this.quotaId = quotaId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public long getTotalQuota() {
        return totalQuota;
    }

    public void setTotalQuota(long totalQuota) {
        this.totalQuota = totalQuota;
    }

    public long getUsedSpace() {
        return usedSpace;
    }

    public void setUsedSpace(long usedSpace) {
        this.usedSpace = usedSpace;
    }

    public long getAvailableSpace() {
        return totalQuota - usedSpace;
    }

    public double getUsagePercentage() {
        if (totalQuota <= 0) {
            return 0;
        }
        return (usedSpace * 100.0) / totalQuota;
    }

    public String getFormattedTotalQuota() {
        return formatSize(totalQuota);
    }

    public String getFormattedUsedSpace() {
        return formatSize(usedSpace);
    }

    public String getFormattedAvailableSpace() {
        return formatSize(getAvailableSpace());
    }

    private String formatSize(long size) {
        if (size < 1024) {
            return size + " B";
        } else if (size < 1024 * 1024) {
            return String.format("%.2f KB", size / 1024.0);
        } else if (size < 1024 * 1024 * 1024) {
            return String.format("%.2f MB", size / (1024.0 * 1024.0));
        } else if (size < 1024L * 1024 * 1024 * 1024) {
            return String.format("%.2f GB", size / (1024.0 * 1024.0 * 1024.0));
        } else {
            return String.format("%.2f TB", size / (1024.0 * 1024.0 * 1024.0 * 1024.0));
        }
    }
}
