package com.distributed.server.service;

import com.distributed.common.model.CacheEntry;
import com.distributed.common.model.CacheNode;
import com.distributed.common.model.CacheNode.CacheStatus;
import com.distributed.common.model.CacheNode.NodeType;
import com.distributed.common.util.IdGenerator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class EdgeCacheService {
    private static final Logger logger = LogManager.getLogger(EdgeCacheService.class);
    
    private final Map<String, CacheNode> cacheNodes = new ConcurrentHashMap<>();
    private final Map<String, CacheEntry> cacheEntries = new ConcurrentHashMap<>();
    private final Map<String, List<String>> fileToNodes = new ConcurrentHashMap<>();
    
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    
    private static final long HEARTBEAT_TIMEOUT = 30 * 1000;
    private static final long CLEANUP_INTERVAL = 10 * 1000;
    private static final long DEFAULT_CACHE_SIZE = 10 * 1024 * 1024 * 1024L;

    public EdgeCacheService() {
        startMaintenanceTasks();
    }

    private void startMaintenanceTasks() {
        scheduler.scheduleAtFixedRate(
            this::checkNodeHealth,
            10, 10, TimeUnit.SECONDS
        );
        
        scheduler.scheduleAtFixedRate(
            this::cleanupExpiredEntries,
            30, 30, TimeUnit.MINUTES
        );
        
        logger.info("边缘缓存协调服务已启动");
    }

    public CacheNode registerNode(String nodeName, String nodeType, 
                                    String host, int cachePort,
                                    long totalCacheSize, int maxCacheItems) {
        String nodeId = "CACHE_" + IdGenerator.generateId();
        
        CacheNode node = new CacheNode();
        node.setNodeId(nodeId);
        node.setNodeName(nodeName);
        node.setNodeType(nodeType != null ? nodeType : NodeType.OTHER.name());
        node.setHost(host);
        node.setCachePort(cachePort);
        node.setTotalCacheSize(totalCacheSize > 0 ? totalCacheSize : DEFAULT_CACHE_SIZE);
        node.setMaxCacheItems(maxCacheItems > 0 ? maxCacheItems : 1000);
        node.setStatus(CacheStatus.ONLINE.name());
        node.updateHeartbeat();
        
        cacheNodes.put(nodeId, node);
        
        logger.info("缓存节点已注册: nodeId=" + nodeId + 
            ", name=" + nodeName + 
            ", host=" + host + ":" + cachePort);
        
        return node;
    }

    public boolean unregisterNode(String nodeId) {
        CacheNode node = cacheNodes.remove(nodeId);
        if (node != null) {
            List<String> entriesToRemove = new ArrayList<>();
            for (Map.Entry<String, CacheEntry> entry : cacheEntries.entrySet()) {
                if (nodeId.equals(entry.getValue().getNodeId())) {
                    entriesToRemove.add(entry.getKey());
                }
            }
            
            for (String key : entriesToRemove) {
                removeFromFileMapping(key);
                cacheEntries.remove(key);
            }
            
            logger.info("缓存节点已注销: nodeId=" + nodeId);
            return true;
        }
        return false;
    }

    public boolean heartbeat(String nodeId, double cpuUsage, double memoryUsage, 
                              long usedCacheSize, int currentCacheItems) {
        CacheNode node = cacheNodes.get(nodeId);
        if (node == null) {
            return false;
        }
        
        node.updateHeartbeat();
        node.setCpuUsage(cpuUsage);
        node.setMemoryUsage(memoryUsage);
        node.setUsedCacheSize(usedCacheSize);
        node.setCurrentCacheItems(currentCacheItems);
        
        return true;
    }

    public CacheEntry findCacheEntry(String fileId) {
        List<String> nodeIds = fileToNodes.get(fileId);
        if (nodeIds == null || nodeIds.isEmpty()) {
            return null;
        }
        
        List<CacheEntry> availableEntries = new ArrayList<>();
        for (String nodeId : nodeIds) {
            String cacheKey = fileId + "_" + nodeId;
            CacheEntry entry = cacheEntries.get(cacheKey);
            if (entry != null) {
                CacheNode node = cacheNodes.get(nodeId);
                if (node != null && node.isAvailable() && !entry.isExpired()) {
                    availableEntries.add(entry);
                }
            }
        }
        
        if (availableEntries.isEmpty()) {
            return null;
        }
        
        availableEntries.sort((e1, e2) -> {
            CacheNode n1 = cacheNodes.get(e1.getNodeId());
            CacheNode n2 = cacheNodes.get(e2.getNodeId());
            
            double score1 = calculateNodeScore(n1, e1);
            double score2 = calculateNodeScore(n2, e2);
            
            return Double.compare(score2, score1);
        });
        
        CacheEntry best = availableEntries.get(0);
        best.access();
        
        CacheNode node = cacheNodes.get(best.getNodeId());
        if (node != null) {
            node.incrementHit();
            node.addBytesServed(best.getFileSize());
        }
        
        logger.debug("缓存命中: fileId=" + fileId + 
            ", node=" + best.getNodeId() +
            ", accessCount=" + best.getAccessCount());
        
        return best;
    }

    private double calculateNodeScore(CacheNode node, CacheEntry entry) {
        if (node == null) {
            return 0;
        }
        
        double score = 0;
        
        double hitRate = node.getHitRate();
        score += hitRate * 0.3;
        
        double availableRatio = node.getAvailableCacheRatio();
        score += availableRatio * 0.2;
        
        double cpuScore = 100 - node.getCpuUsage();
        double memoryScore = 100 - node.getMemoryUsage();
        score += (cpuScore + memoryScore) * 0.2;
        
        double accessFreq = entry.getAccessFrequency();
        score += Math.min(accessFreq * 10, 20);
        
        String nodeType = node.getNodeType();
        if (NodeType.SERVER.name().equals(nodeType)) {
            score += 15;
        } else if (NodeType.NAS.name().equals(nodeType)) {
            score += 10;
        } else if (NodeType.DESKTOP.name().equals(nodeType)) {
            score += 5;
        }
        
        return score;
    }

    public boolean registerCacheEntry(String fileId, String fileName, long fileSize,
                                        String nodeId, String nodeHost, int nodeCachePort) {
        CacheNode node = cacheNodes.get(nodeId);
        if (node == null) {
            logger.warn("缓存节点不存在: nodeId=" + nodeId);
            return false;
        }
        
        String cacheKey = fileId + "_" + nodeId;
        
        CacheEntry entry = new CacheEntry();
        entry.setCacheKey(cacheKey);
        entry.setFileId(fileId);
        entry.setFileName(fileName);
        entry.setFileSize(fileSize);
        entry.setNodeId(nodeId);
        entry.setNodeHost(nodeHost);
        entry.setNodeCachePort(nodeCachePort);
        
        cacheEntries.put(cacheKey, entry);
        
        fileToNodes.computeIfAbsent(fileId, k -> new ArrayList<>()).add(nodeId);
        
        logger.info("缓存条目已注册: fileId=" + fileId + 
            ", node=" + nodeId + 
            ", size=" + fileSize);
        
        return true;
    }

    public boolean invalidateCache(String fileId) {
        List<String> nodeIds = fileToNodes.remove(fileId);
        if (nodeIds == null) {
            return false;
        }
        
        int removedCount = 0;
        for (String nodeId : nodeIds) {
            String cacheKey = fileId + "_" + nodeId;
            if (cacheEntries.remove(cacheKey) != null) {
                removedCount++;
            }
        }
        
        logger.info("缓存已失效: fileId=" + fileId + ", 移除 " + removedCount + " 个条目");
        return removedCount > 0;
    }

    private void checkNodeHealth() {
        long now = System.currentTimeMillis();
        List<String> staleNodes = new ArrayList<>();
        
        for (Map.Entry<String, CacheNode> entry : cacheNodes.entrySet()) {
            CacheNode node = entry.getValue();
            if (now - node.getLastHeartbeat() > HEARTBEAT_TIMEOUT) {
                node.setStatus(CacheStatus.OFFLINE.name());
                staleNodes.add(entry.getKey());
                logger.warn("缓存节点超时: nodeId=" + entry.getKey() + 
                    ", name=" + node.getNodeName());
            }
        }
    }

    private void cleanupExpiredEntries() {
        List<String> expiredKeys = new ArrayList<>();
        
        for (Map.Entry<String, CacheEntry> entry : cacheEntries.entrySet()) {
            if (entry.getValue().isExpired()) {
                expiredKeys.add(entry.getKey());
            }
        }
        
        for (String key : expiredKeys) {
            removeFromFileMapping(key);
            cacheEntries.remove(key);
        }
        
        if (!expiredKeys.isEmpty()) {
            logger.info("清理过期缓存条目: 已清理 " + expiredKeys.size() + " 个");
        }
    }

    private void removeFromFileMapping(String cacheKey) {
        for (Map.Entry<String, List<String>> entry : fileToNodes.entrySet()) {
            List<String> nodeIds = entry.getValue();
            Iterator<String> iter = nodeIds.iterator();
            while (iter.hasNext()) {
                String nodeId = iter.next();
                String expectedKey = entry.getKey() + "_" + nodeId;
                if (cacheKey.equals(expectedKey)) {
                    iter.remove();
                    break;
                }
            }
            if (nodeIds.isEmpty()) {
                fileToNodes.remove(entry.getKey());
            }
        }
    }

    public List<CacheNode> getAllNodes() {
        return new ArrayList<>(cacheNodes.values());
    }

    public List<CacheNode> getAvailableNodes() {
        return cacheNodes.values().stream()
            .filter(CacheNode::isAvailable)
            .collect(Collectors.toList());
    }

    public CacheNode getNode(String nodeId) {
        return cacheNodes.get(nodeId);
    }

    public int getNodeCount() {
        return cacheNodes.size();
    }

    public int getEntryCount() {
        return cacheEntries.size();
    }

    public long getTotalCacheSize() {
        return cacheNodes.values().stream()
            .mapToLong(CacheNode::getTotalCacheSize)
            .sum();
    }

    public double getOverallHitRate() {
        if (cacheNodes.isEmpty()) {
            return 0.0;
        }
        
        int totalHits = 0;
        int totalMisses = 0;
        
        for (CacheNode node : cacheNodes.values()) {
            totalHits += node.getHitCount();
            totalMisses += node.getMissCount();
        }
        
        int total = totalHits + totalMisses;
        if (total == 0) {
            return 0.0;
        }
        
        return (double) totalHits / total * 100;
    }

    public void shutdown() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        
        cacheNodes.clear();
        cacheEntries.clear();
        fileToNodes.clear();
        
        logger.info("边缘缓存协调服务已关闭");
    }

    public static class CacheStats {
        private int nodeCount;
        private int availableNodeCount;
        private int entryCount;
        private long totalCacheSize;
        private long usedCacheSize;
        private double overallHitRate;

        public int getNodeCount() { return nodeCount; }
        public void setNodeCount(int nodeCount) { this.nodeCount = nodeCount; }
        public int getAvailableNodeCount() { return availableNodeCount; }
        public void setAvailableNodeCount(int availableNodeCount) { this.availableNodeCount = availableNodeCount; }
        public int getEntryCount() { return entryCount; }
        public void setEntryCount(int entryCount) { this.entryCount = entryCount; }
        public long getTotalCacheSize() { return totalCacheSize; }
        public void setTotalCacheSize(long totalCacheSize) { this.totalCacheSize = totalCacheSize; }
        public long getUsedCacheSize() { return usedCacheSize; }
        public void setUsedCacheSize(long usedCacheSize) { this.usedCacheSize = usedCacheSize; }
        public double getOverallHitRate() { return overallHitRate; }
        public void setOverallHitRate(double overallHitRate) { this.overallHitRate = overallHitRate; }
    }

    public CacheStats getStats() {
        CacheStats stats = new CacheStats();
        stats.setNodeCount(cacheNodes.size());
        stats.setAvailableNodeCount((int) cacheNodes.values().stream().filter(CacheNode::isAvailable).count());
        stats.setEntryCount(cacheEntries.size());
        stats.setTotalCacheSize(getTotalCacheSize());
        stats.setUsedCacheSize(cacheNodes.values().stream().mapToLong(CacheNode::getUsedCacheSize).sum());
        stats.setOverallHitRate(getOverallHitRate());
        return stats;
    }
}
