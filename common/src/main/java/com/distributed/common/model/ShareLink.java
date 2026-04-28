package com.distributed.common.model;

import java.io.Serializable;
import java.time.LocalDateTime;

public class ShareLink implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String linkId;
    private String fileId;
    private String shareCode;
    private LocalDateTime createTime;
    private LocalDateTime expireTime;
    private String creatorId;
    private int downloadCount;
    private int maxDownloads;
    private boolean isActive;

    public ShareLink() {
        this.createTime = LocalDateTime.now();
        this.downloadCount = 0;
        this.isActive = true;
    }

    public String getLinkId() {
        return linkId;
    }

    public void setLinkId(String linkId) {
        this.linkId = linkId;
    }

    public String getFileId() {
        return fileId;
    }

    public void setFileId(String fileId) {
        this.fileId = fileId;
    }

    public String getShareCode() {
        return shareCode;
    }

    public void setShareCode(String shareCode) {
        this.shareCode = shareCode;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    public void setCreateTime(LocalDateTime createTime) {
        this.createTime = createTime;
    }

    public LocalDateTime getExpireTime() {
        return expireTime;
    }

    public void setExpireTime(LocalDateTime expireTime) {
        this.expireTime = expireTime;
    }

    public String getCreatorId() {
        return creatorId;
    }

    public void setCreatorId(String creatorId) {
        this.creatorId = creatorId;
    }

    public int getDownloadCount() {
        return downloadCount;
    }

    public void setDownloadCount(int downloadCount) {
        this.downloadCount = downloadCount;
    }

    public int getMaxDownloads() {
        return maxDownloads;
    }

    public void setMaxDownloads(int maxDownloads) {
        this.maxDownloads = maxDownloads;
    }

    public boolean isActive() {
        return isActive;
    }

    public void setActive(boolean active) {
        isActive = active;
    }

    public boolean isExpired() {
        if (expireTime == null) {
            return false;
        }
        return LocalDateTime.now().isAfter(expireTime);
    }

    public boolean hasReachedMaxDownloads() {
        if (maxDownloads <= 0) {
            return false;
        }
        return downloadCount >= maxDownloads;
    }
}
