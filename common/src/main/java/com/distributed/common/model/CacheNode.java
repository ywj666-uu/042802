package com.distributed.common.model;

import java.io.Serializable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class CacheNode implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String nodeId;
    private String nodeName;
    private String nodeType;
    private String host;
    private int tcpPort;
    private int udpPort;
    private int cachePort;
    
    private long totalCacheSize;
    private long usedCacheSize;
    private int maxCacheItems;
    private int currentCacheItems;
    
    private String status;
    private long lastHeartbeat;
    private long registerTime;
    
    private double cpuUsage;
    private double memoryUsage;
    private long networkSpeed;
    
    private AtomicInteger hitCount = new AtomicInteger(0);
    private AtomicInteger missCount = new AtomicInteger(0);
    private AtomicLong bytesServed = new AtomicLong(0);

    public CacheNode() {
        this.registerTime = System.currentTimeMillis();
        this.lastHeartbeat = System.currentTimeMillis();
        this.status = CacheStatus.ONLINE.name();
    }

    public enum CacheStatus {
        ONLINE("在线"),
        OFFLINE("离线"),
        BUSY("繁忙"),
        MAINTENANCE("维护中");
        
        private final String description;
        
        CacheStatus(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }

    public enum NodeType {
        SERVER("主服务器"),
        DESKTOP("桌面端"),
        LAPTOP("笔记本"),
        RASPBERRY_PI("树莓派"),
        NAS("网络存储"),
        OTHER("其他");
        
        private final String description;
        
        NodeType(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }

    public double getHitRate() {
        int total = hitCount.get() + missCount.get();
        if (total == 0) {
            return 0.0;
        }
        return (double) hitCount.get() / total * 100;
    }

    public double getAvailableCacheRatio() {
        if (totalCacheSize <= 0) {
            return 0.0;
        }
        return (double) (totalCacheSize - usedCacheSize) / totalCacheSize * 100;
    }

    public boolean isAvailable() {
        return CacheStatus.ONLINE.name().equals(status) && getAvailableCacheRatio() > 10;
    }

    public void incrementHit() {
        hitCount.incrementAndGet();
    }

    public void incrementMiss() {
        missCount.incrementAndGet();
    }

    public void addBytesServed(long bytes) {
        bytesServed.addAndGet(bytes);
    }

    public void updateHeartbeat() {
        this.lastHeartbeat = System.currentTimeMillis();
    }

    public boolean isStale(long timeoutMs) {
        return System.currentTimeMillis() - lastHeartbeat > timeoutMs;
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public String getNodeName() {
        return nodeName;
    }

    public void setNodeName(String nodeName) {
        this.nodeName = nodeName;
    }

    public String getNodeType() {
        return nodeType;
    }

    public void setNodeType(String nodeType) {
        this.nodeType = nodeType;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getTcpPort() {
        return tcpPort;
    }

    public void setTcpPort(int tcpPort) {
        this.tcpPort = tcpPort;
    }

    public int getUdpPort() {
        return udpPort;
    }

    public void setUdpPort(int udpPort) {
        this.udpPort = udpPort;
    }

    public int getCachePort() {
        return cachePort;
    }

    public void setCachePort(int cachePort) {
        this.cachePort = cachePort;
    }

    public long getTotalCacheSize() {
        return totalCacheSize;
    }

    public void setTotalCacheSize(long totalCacheSize) {
        this.totalCacheSize = totalCacheSize;
    }

    public long getUsedCacheSize() {
        return usedCacheSize;
    }

    public void setUsedCacheSize(long usedCacheSize) {
        this.usedCacheSize = usedCacheSize;
    }

    public int getMaxCacheItems() {
        return maxCacheItems;
    }

    public void setMaxCacheItems(int maxCacheItems) {
        this.maxCacheItems = maxCacheItems;
    }

    public int getCurrentCacheItems() {
        return currentCacheItems;
    }

    public void setCurrentCacheItems(int currentCacheItems) {
        this.currentCacheItems = currentCacheItems;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public long getLastHeartbeat() {
        return lastHeartbeat;
    }

    public void setLastHeartbeat(long lastHeartbeat) {
        this.lastHeartbeat = lastHeartbeat;
    }

    public long getRegisterTime() {
        return registerTime;
    }

    public void setRegisterTime(long registerTime) {
        this.registerTime = registerTime;
    }

    public double getCpuUsage() {
        return cpuUsage;
    }

    public void setCpuUsage(double cpuUsage) {
        this.cpuUsage = cpuUsage;
    }

    public double getMemoryUsage() {
        return memoryUsage;
    }

    public void setMemoryUsage(double memoryUsage) {
        this.memoryUsage = memoryUsage;
    }

    public long getNetworkSpeed() {
        return networkSpeed;
    }

    public void setNetworkSpeed(long networkSpeed) {
        this.networkSpeed = networkSpeed;
    }

    public int getHitCount() {
        return hitCount.get();
    }

    public int getMissCount() {
        return missCount.get();
    }

    public long getBytesServed() {
        return bytesServed.get();
    }
}
