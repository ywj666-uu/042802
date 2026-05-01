package com.distributed.server.edge;

import com.distributed.server.storage.objectstore.StorageStrategy;
import com.distributed.server.storage.objectstore.UnifiedStorageManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

public class EdgeGatewayService {
    private static final Logger logger = LogManager.getLogger(EdgeGatewayService.class);
    
    private static volatile EdgeGatewayService instance;
    
    private final Map<String, EdgeNode> edgeNodes = new ConcurrentHashMap<>();
    private final Map<String, List<EdgeNode>> factoryNodes = new ConcurrentHashMap<>();
    private final Map<String, List<EdgeNode>> locationNodes = new ConcurrentHashMap<>();
    
    private final Map<String, DataPipeline> dataPipelines = new ConcurrentHashMap<>();
    private final Map<String, CachedData> edgeCache = new ConcurrentHashMap<>();
    
    private final UnifiedStorageManager storageManager;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    
    private final AtomicLong totalDataProcessed = new AtomicLong(0);
    private final AtomicLong totalDataCached = new AtomicLong(0);
    private final AtomicLong totalDataSynced = new AtomicLong(0);
    
    private final ReadWriteLock nodeLock = new ReentrantReadWriteLock();
    private final ReadWriteLock pipelineLock = new ReentrantReadWriteLock();
    
    private int cacheTtlMinutes = 30;
    private int maxCacheSizeMB = 1024;
    private int heartbeatTimeoutSeconds = 30;
    
    private boolean enabled = true;

    private EdgeGatewayService(UnifiedStorageManager storageManager) {
        this.storageManager = storageManager;
        initialize();
    }

    public static synchronized EdgeGatewayService getInstance(UnifiedStorageManager storageManager) {
        if (instance == null) {
            instance = new EdgeGatewayService(storageManager);
        }
        return instance;
    }

    public static EdgeGatewayService getInstance() {
        if (instance == null) {
            throw new IllegalStateException("EdgeGatewayService not initialized. Call getInstance(storageManager) first.");
        }
        return instance;
    }

    private void initialize() {
        scheduler.scheduleAtFixedRate(this::checkNodeHeartbeats, 10, 10, TimeUnit.SECONDS);
        scheduler.scheduleAtFixedRate(this::cleanExpiredCache, 30, 30, TimeUnit.MINUTES);
        scheduler.scheduleAtFixedRate(this::syncToCloud, 1, 1, TimeUnit.MINUTES);
        
        initializeDefaultPipelines();
        
        logger.info("边缘计算网关服务初始化成功");
    }

    private void initializeDefaultPipelines() {
        DataPipeline iotPipeline = new DataPipeline.Builder("iot-sensor-pipeline")
            .description("IoT传感器数据处理管道")
            .sourceType(DataSourceType.INDUSTRIAL_IOT)
            .addProcessor(new DataCompressor())
            .addProcessor(new DataAggregator())
            .addProcessor(new AnomalyDetector())
            .storageTier(StorageStrategy.StorageTier.HOT)
            .dataClassification(StorageStrategy.DataClassification.IOT_SENSOR)
            .syncToCloud(true)
            .syncIntervalMinutes(5)
            .build();
        registerPipeline(iotPipeline);
        
        DataPipeline videoPipeline = new DataPipeline.Builder("video-pipeline")
            .description("视频数据处理管道")
            .sourceType(DataSourceType.SURVEILLANCE_CAMERA)
            .addProcessor(new FrameExtractor())
            .addProcessor(new MetadataExtractor())
            .storageTier(StorageStrategy.StorageTier.WARM)
            .dataClassification(StorageStrategy.DataClassification.TOURISM_VIDEO)
            .syncToCloud(true)
            .syncIntervalMinutes(30)
            .build();
        registerPipeline(videoPipeline);
        
        DataPipeline cadPipeline = new DataPipeline.Builder("cad-pipeline")
            .description("CAD图纸处理管道")
            .sourceType(DataSourceType.DESKTOP_APPLICATION)
            .addProcessor(new MetadataExtractor())
            .addProcessor(new VersionTracker())
            .storageTier(StorageStrategy.StorageTier.HOT)
            .dataClassification(StorageStrategy.DataClassification.AUTO_CAD)
            .syncToCloud(true)
            .syncIntervalMinutes(15)
            .build();
        registerPipeline(cadPipeline);
        
        DataPipeline logPipeline = new DataPipeline.Builder("log-pipeline")
            .description("生产日志处理管道")
            .sourceType(DataSourceType.INDUSTRIAL_LOG)
            .addProcessor(new LogParser())
            .addProcessor(new LogAggregator())
            .storageTier(StorageStrategy.StorageTier.COLD)
            .dataClassification(StorageStrategy.DataClassification.AUTO_LOG)
            .syncToCloud(true)
            .syncIntervalMinutes(60)
            .build();
        registerPipeline(logPipeline);
        
        logger.info("默认数据处理管道已初始化，共 " + dataPipelines.size() + " 个");
    }

    public void registerNode(EdgeNode node) {
        nodeLock.writeLock().lock();
        try {
            edgeNodes.put(node.getNodeId(), node);
            
            if (node.getFactoryId() != null) {
                factoryNodes.computeIfAbsent(node.getFactoryId(), k -> new ArrayList<>()).add(node);
            }
            
            if (node.getLocation() != null) {
                locationNodes.computeIfAbsent(node.getLocation(), k -> new ArrayList<>()).add(node);
            }
            
            logger.info("边缘节点已注册: nodeId=" + node.getNodeId() + 
                ", type=" + node.getNodeType() + 
                ", host=" + node.getHost());
        } finally {
            nodeLock.writeLock().unlock();
        }
    }

    public void unregisterNode(String nodeId) {
        nodeLock.writeLock().lock();
        try {
            EdgeNode node = edgeNodes.remove(nodeId);
            if (node != null) {
                if (node.getFactoryId() != null) {
                    List<EdgeNode> nodes = factoryNodes.get(node.getFactoryId());
                    if (nodes != null) {
                        nodes.removeIf(n -> n.getNodeId().equals(nodeId));
                    }
                }
                
                if (node.getLocation() != null) {
                    List<EdgeNode> nodes = locationNodes.get(node.getLocation());
                    if (nodes != null) {
                        nodes.removeIf(n -> n.getNodeId().equals(nodeId));
                    }
                }
                
                logger.info("边缘节点已注销: nodeId=" + nodeId);
            }
        } finally {
            nodeLock.writeLock().unlock();
        }
    }

    public void updateNodeHeartbeat(String nodeId, NodeStatus status, 
                                    double cpuUsage, long availableMemory, long availableStorage) {
        nodeLock.readLock().lock();
        try {
            EdgeNode node = edgeNodes.get(nodeId);
            if (node != null) {
                node.setLastHeartbeat(System.currentTimeMillis());
                node.setStatus(status);
                node.setCpuUsage(cpuUsage);
                node.setAvailableMemory(availableMemory);
                node.setAvailableStorage(availableStorage);
                
                logger.trace("节点心跳更新: nodeId=" + nodeId + 
                    ", status=" + status + 
                    ", cpuUsage=" + cpuUsage + "%");
            }
        } finally {
            nodeLock.readLock().unlock();
        }
    }

    private void checkNodeHeartbeats() {
        long now = System.currentTimeMillis();
        long timeoutThreshold = heartbeatTimeoutSeconds * 1000L;
        
        nodeLock.readLock().lock();
        try {
            for (EdgeNode node : edgeNodes.values()) {
                if (node.getStatus() == NodeStatus.ONLINE) {
                    long timeSinceHeartbeat = now - node.getLastHeartbeat();
                    if (timeSinceHeartbeat > timeoutThreshold) {
                        node.setStatus(NodeStatus.OFFLINE);
                        logger.warn("节点心跳超时，标记为离线: nodeId=" + node.getNodeId());
                    }
                }
            }
        } finally {
            nodeLock.readLock().unlock();
        }
    }

    public EdgeNode getNode(String nodeId) {
        return edgeNodes.get(nodeId);
    }

    public List<EdgeNode> getAllNodes() {
        return new ArrayList<>(edgeNodes.values());
    }

    public List<EdgeNode> getOnlineNodes() {
        List<EdgeNode> online = new ArrayList<>();
        for (EdgeNode node : edgeNodes.values()) {
            if (node.isOnline()) {
                online.add(node);
            }
        }
        return online;
    }

    public List<EdgeNode> getNodesByFactory(String factoryId) {
        List<EdgeNode> nodes = factoryNodes.get(factoryId);
        return nodes != null ? new ArrayList<>(nodes) : new ArrayList<>();
    }

    public List<EdgeNode> getNodesByType(String nodeType) {
        List<EdgeNode> result = new ArrayList<>();
        for (EdgeNode node : edgeNodes.values()) {
            if (nodeType.equals(node.getNodeType())) {
                result.add(node);
            }
        }
        return result;
    }

    public EdgeNode findBestNodeForTask(TaskType taskType, String factoryId) {
        List<EdgeNode> candidates;
        
        if (factoryId != null) {
            candidates = getNodesByFactory(factoryId);
        } else {
            candidates = getOnlineNodes();
        }
        
        if (candidates.isEmpty()) {
            return null;
        }
        
        List<EdgeNode> availableNodes = new ArrayList<>();
        for (EdgeNode node : candidates) {
            if (node.isAvailable()) {
                availableNodes.add(node);
            }
        }
        
        if (availableNodes.isEmpty()) {
            return candidates.get(0);
        }
        
        double bestScore = -1;
        EdgeNode bestNode = null;
        
        for (EdgeNode node : availableNodes) {
            double score = calculateNodeScore(node, taskType);
            if (score > bestScore) {
                bestScore = score;
                bestNode = node;
            }
        }
        
        return bestNode;
    }

    private double calculateNodeScore(EdgeNode node, TaskType taskType) {
        double score = 0.0;
        
        double memoryScore = (double) node.getAvailableMemory() / Math.max(node.getTotalMemory(), 1) * 30;
        score += memoryScore;
        
        double cpuScore = (100 - node.getCpuUsage()) * 0.3;
        score += cpuScore;
        
        double storageScore = (double) node.getAvailableStorage() / Math.max(node.getTotalStorage(), 1) * 20;
        score += storageScore;
        
        String nodeType = node.getNodeType();
        if (taskType == TaskType.DATA_PROCESSING) {
            if (EdgeNode.NODE_TYPE_GATEWAY.equals(nodeType)) {
                score += 20;
            } else if (EdgeNode.NODE_TYPE_INDUSTRIAL.equals(nodeType)) {
                score += 15;
            }
        } else if (taskType == TaskType.VIDEO_ANALYSIS) {
            if (EdgeNode.NODE_TYPE_GATEWAY.equals(nodeType)) {
                score += 25;
            } else if (EdgeNode.NODE_TYPE_DESKTOP.equals(nodeType)) {
                score += 20;
            }
        } else if (taskType == TaskType.CAD_PROCESSING) {
            if (EdgeNode.NODE_TYPE_DESKTOP.equals(nodeType)) {
                score += 25;
            }
        }
        
        score += node.getPriority();
        
        return score;
    }

    public void registerPipeline(DataPipeline pipeline) {
        pipelineLock.writeLock().lock();
        try {
            dataPipelines.put(pipeline.getId(), pipeline);
            logger.info("数据管道已注册: pipelineId=" + pipeline.getId());
        } finally {
            pipelineLock.writeLock().unlock();
        }
    }

    public DataPipeline getPipeline(String pipelineId) {
        return dataPipelines.get(pipelineId);
    }

    public ProcessedData processData(String pipelineId, RawData rawData) throws ProcessingException {
        DataPipeline pipeline = dataPipelines.get(pipelineId);
        if (pipeline == null) {
            throw new ProcessingException("管道不存在: " + pipelineId);
        }
        
        ProcessedData result = new ProcessedData();
        result.setRawData(rawData);
        result.setPipelineId(pipelineId);
        result.setStartTime(System.currentTimeMillis());
        
        try {
            for (DataProcessor processor : pipeline.getProcessors()) {
                result = processor.process(result);
                logger.trace("数据处理步骤完成: processor=" + processor.getName());
            }
            
            result.setStatus(ProcessedData.Status.COMPLETED);
            
            if (pipeline.isCacheEnabled()) {
                cacheData(pipeline.getCacheKeyPrefix(), result);
            }
            
            if (pipeline.isSyncToCloud()) {
                scheduleSync(result, pipeline);
            }
            
            if (pipeline.isPersistToStorage() && storageManager != null) {
                persistToStorage(result, pipeline);
            }
            
            totalDataProcessed.addAndGet(result.getProcessedSize());
            
        } catch (Exception e) {
            result.setStatus(ProcessedData.Status.FAILED);
            result.setErrorMessage(e.getMessage());
            logger.error("数据处理失败: pipeline=" + pipelineId, e);
            throw new ProcessingException("数据处理失败: " + e.getMessage(), e);
        }
        
        result.setEndTime(System.currentTimeMillis());
        
        logger.debug("数据处理完成: pipeline=" + pipelineId + 
            ", rawSize=" + rawData.getData().length + 
            ", processedSize=" + result.getProcessedSize() + 
            ", duration=" + (result.getEndTime() - result.getStartTime()) + "ms");
        
        return result;
    }

    private void cacheData(String keyPrefix, ProcessedData data) {
        String key = keyPrefix + ":" + UUID.randomUUID();
        CachedData cached = new CachedData(key, data);
        
        int sizeBytes = data.getProcessedData() != null ? data.getProcessedData().length : 0;
        long currentCacheSize = totalDataCached.get();
        
        if (currentCacheSize + sizeBytes > maxCacheSizeMB * 1024L * 1024L) {
            cleanExpiredCache();
        }
        
        edgeCache.put(key, cached);
        totalDataCached.addAndGet(sizeBytes);
        
        logger.trace("数据已缓存: key=" + key + ", size=" + sizeBytes + " bytes");
    }

    private void cleanExpiredCache() {
        long now = System.currentTimeMillis();
        long expireThreshold = cacheTtlMinutes * 60 * 1000L;
        
        List<String> expiredKeys = new ArrayList<>();
        
        for (Map.Entry<String, CachedData> entry : edgeCache.entrySet()) {
            if (now - entry.getValue().getCacheTime() > expireThreshold) {
                expiredKeys.add(entry.getKey());
            }
        }
        
        for (String key : expiredKeys) {
            CachedData removed = edgeCache.remove(key);
            if (removed != null && removed.getData() != null && removed.getData().getProcessedData() != null) {
                totalDataCached.addAndGet(-removed.getData().getProcessedData().length);
            }
        }
        
        if (!expiredKeys.isEmpty()) {
            logger.debug("已清理过期缓存: " + expiredKeys.size() + " 项");
        }
    }

    private void scheduleSync(ProcessedData data, DataPipeline pipeline) {
        data.setSyncPending(true);
        data.setSyncIntervalMinutes(pipeline.getSyncIntervalMinutes());
        logger.debug("数据已标记为待同步: syncInterval=" + pipeline.getSyncIntervalMinutes() + "min");
    }

    private void syncToCloud() {
        int syncedCount = 0;
        long now = System.currentTimeMillis();
        
        for (ProcessedData data : getPendingSyncData()) {
            if (data.isSyncPending()) {
                long timeSinceProcess = now - data.getEndTime();
                long syncIntervalMs = data.getSyncIntervalMinutes() * 60 * 1000L;
                
                if (timeSinceProcess >= syncIntervalMs) {
                    try {
                        syncDataToCloud(data);
                        data.setSyncPending(false);
                        data.setSyncedTime(now);
                        syncedCount++;
                    } catch (Exception e) {
                        logger.error("同步数据到云端失败", e);
                    }
                }
            }
        }
        
        if (syncedCount > 0) {
            logger.info("已同步数据到云端: " + syncedCount + " 项");
        }
    }

    private List<ProcessedData> getPendingSyncData() {
        List<ProcessedData> pending = new ArrayList<>();
        for (CachedData cached : edgeCache.values()) {
            if (cached.getData() != null && cached.getData().isSyncPending()) {
                pending.add(cached.getData());
            }
        }
        return pending;
    }

    private void syncDataToCloud(ProcessedData data) throws Exception {
        if (storageManager == null) {
            return;
        }
        
        DataPipeline pipeline = dataPipelines.get(data.getPipelineId());
        StorageStrategy.DataClassification classification = 
            pipeline != null ? pipeline.getDataClassification() : 
            StorageStrategy.DataClassification.GENERAL;
        
        String objectKey = generateObjectKey(data, classification);
        
        if (data.getProcessedData() != null) {
            storageManager.uploadBytes(data.getProcessedData(), objectKey, classification);
        }
        
        totalDataSynced.addAndGet(data.getProcessedSize());
        
        logger.debug("数据已同步到云端: objectKey=" + objectKey);
    }

    private void persistToStorage(ProcessedData data, DataPipeline pipeline) throws Exception {
        if (storageManager == null) {
            return;
        }
        
        String objectKey = generateObjectKey(data, pipeline.getDataClassification());
        
        if (data.getProcessedData() != null) {
            storageManager.uploadBytes(
                data.getProcessedData(), 
                objectKey, 
                pipeline.getDataClassification()
            );
        }
        
        logger.debug("数据已持久化到存储: objectKey=" + objectKey);
    }

    private String generateObjectKey(ProcessedData data, StorageStrategy.DataClassification classification) {
        UUID uuid = UUID.randomUUID();
        long timestamp = System.currentTimeMillis();
        return classification.name().toLowerCase() + "/" + 
            (timestamp / (24 * 60 * 60 * 1000L)) + "/" + 
            uuid + ".dat";
    }

    public CachedData getCachedData(String key) {
        return edgeCache.get(key);
    }

    public int getOnlineNodeCount() {
        int count = 0;
        for (EdgeNode node : edgeNodes.values()) {
            if (node.isOnline()) {
                count++;
            }
        }
        return count;
    }

    public int getPipelineCount() {
        return dataPipelines.size();
    }

    public long getTotalDataProcessed() {
        return totalDataProcessed.get();
    }

    public long getTotalDataCached() {
        return totalDataCached.get();
    }

    public long getTotalDataSynced() {
        return totalDataSynced.get();
    }

    public void shutdown() {
        enabled = false;
        
        for (CachedData cached : edgeCache.values()) {
            if (cached.getData() != null && cached.getData().isSyncPending()) {
                try {
                    syncDataToCloud(cached.getData());
                } catch (Exception e) {
                    logger.warn("关闭前同步数据失败", e);
                }
            }
        }
        
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
        
        edgeCache.clear();
        edgeNodes.clear();
        factoryNodes.clear();
        locationNodes.clear();
        
        instance = null;
        
        logger.info("边缘计算网关服务已关闭");
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getCacheTtlMinutes() {
        return cacheTtlMinutes;
    }

    public void setCacheTtlMinutes(int cacheTtlMinutes) {
        this.cacheTtlMinutes = cacheTtlMinutes;
    }

    public int getMaxCacheSizeMB() {
        return maxCacheSizeMB;
    }

    public void setMaxCacheSizeMB(int maxCacheSizeMB) {
        this.maxCacheSizeMB = maxCacheSizeMB;
    }

    public int getHeartbeatTimeoutSeconds() {
        return heartbeatTimeoutSeconds;
    }

    public void setHeartbeatTimeoutSeconds(int heartbeatTimeoutSeconds) {
        this.heartbeatTimeoutSeconds = heartbeatTimeoutSeconds;
    }

    public enum TaskType {
        DATA_PROCESSING,
        VIDEO_ANALYSIS,
        CAD_PROCESSING,
        LOG_ANALYSIS,
        GENERAL
    }

    public enum DataSourceType {
        INDUSTRIAL_IOT,
        SURVEILLANCE_CAMERA,
        DESKTOP_APPLICATION,
        INDUSTRIAL_LOG,
        MOBILE_DEVICE,
        OTHER
    }
}

class ProcessingException extends Exception {
    public ProcessingException(String message) {
        super(message);
    }
    
    public ProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
