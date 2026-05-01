package com.distributed.common.model;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class CacheEntry implements Serializable, Comparable<CacheEntry> {
    private static final long serialVersionUID = 1L;
    
    private String cacheKey;
    private String fileId;
    private String fileName;
    private long fileSize;
    private String fileType;
    
    private String nodeId;
    private String nodeHost;
    private int nodeCachePort;
    
    private AtomicInteger accessCount = new AtomicInteger(0);
    private AtomicLong lastAccessTime = new AtomicLong(System.currentTimeMillis());
    private long createTime;
    
    private long ttl;
    private boolean pinned;

    public CacheEntry() {
        this.createTime = System.currentTimeMillis();
        this.ttl = 24 * 60 * 60 * 1000;
        this.pinned = false;
    }

    public CacheEntry(String cacheKey, String fileId, long fileSize) {
        this();
        this.cacheKey = cacheKey;
        this.fileId = fileId;
        this.fileSize = fileSize;
    }

    public void access() {
        accessCount.incrementAndGet();
        lastAccessTime.set(System.currentTimeMillis());
    }

    public boolean isExpired() {
        if (pinned) {
            return false;
        }
        return System.currentTimeMillis() - lastAccessTime.get() > ttl;
    }

    public long getAge() {
        return System.currentTimeMillis() - createTime;
    }

    public long getIdleTime() {
        return System.currentTimeMillis() - lastAccessTime.get();
    }

    public double getAccessFrequency() {
        long ageMs = getAge();
        if (ageMs <= 0) {
            return 0;
        }
        double ageHours = (double) ageMs / (60 * 60 * 1000);
        return (double) accessCount.get() / ageHours;
    }

    @Override
    public int compareTo(CacheEntry other) {
        if (this.pinned && !other.pinned) {
            return 1;
        }
        if (!this.pinned && other.pinned) {
            return -1;
        }
        
        double thisScore = this.getAccessFrequency();
        double otherScore = other.getAccessFrequency();
        
        return Double.compare(thisScore, otherScore);
    }

    public String getCacheKey() {
        return cacheKey;
    }

    public void setCacheKey(String cacheKey) {
        this.cacheKey = cacheKey;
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

    public String getFileType() {
        return fileType;
    }

    public void setFileType(String fileType) {
        this.fileType = fileType;
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public String getNodeHost() {
        return nodeHost;
    }

    public void setNodeHost(String nodeHost) {
        this.nodeHost = nodeHost;
    }

    public int getNodeCachePort() {
        return nodeCachePort;
    }

    public void setNodeCachePort(int nodeCachePort) {
        this.nodeCachePort = nodeCachePort;
    }

    public int getAccessCount() {
        return accessCount.get();
    }

    public void setAccessCount(int count) {
        this.accessCount.set(count);
    }

    public long getLastAccessTime() {
        return lastAccessTime.get();
    }

    public void setLastAccessTime(long time) {
        this.lastAccessTime.set(time);
    }

    public long getCreateTime() {
        return createTime;
    }

    public void setCreateTime(long createTime) {
        this.createTime = createTime;
    }

    public long getTtl() {
        return ttl;
    }

    public void setTtl(long ttl) {
        this.ttl = ttl;
    }

    public boolean isPinned() {
        return pinned;
    }

    public void setPinned(boolean pinned) {
        this.pinned = pinned;
    }
}
