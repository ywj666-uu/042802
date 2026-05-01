package com.distributed.server.storage.objectstore;

import com.distributed.server.storage.FileStorageService;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.InputStream;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static com.distributed.server.storage.objectstore.StorageStrategy.StorageTier;

public class UnifiedStorageManager {
    private static final Logger logger = LogManager.getLogger(UnifiedStorageManager.class);
    
    private static volatile UnifiedStorageManager instance;
    
    private final Map<StorageTier, StorageStrategy> tieredStorages = new ConcurrentHashMap<>();
    private final Map<String, ObjectMetadata> objectMetadata = new ConcurrentHashMap<>();
    
    private StorageStrategy defaultStrategy;
    private StorageTier defaultTier = StorageTier.HOT;
    
    private final Map<StorageStrategy.DataClassification, TieringRule> tieringRules = new ConcurrentHashMap<>();
    
    private final AtomicLong totalUploads = new AtomicLong(0);
    private final AtomicLong totalDownloads = new AtomicLong(0);
    private final AtomicLong totalMigrations = new AtomicLong(0);

    private UnifiedStorageManager() {
        initializeTieringRules();
    }

    public static synchronized UnifiedStorageManager getInstance() {
        if (instance == null) {
            instance = new UnifiedStorageManager();
        }
        return instance;
    }

    private void initializeTieringRules() {
        tieringRules.put(StorageStrategy.DataClassification.AUTO_CAD, 
            new TieringRule(StorageTier.HOT, 30, StorageTier.WARM, 180, StorageTier.COLD));
        tieringRules.put(StorageStrategy.DataClassification.AUTO_MODEL, 
            new TieringRule(StorageTier.HOT, 30, StorageTier.WARM, 180, StorageTier.COLD));
        tieringRules.put(StorageStrategy.DataClassification.AUTO_LOG, 
            new TieringRule(StorageTier.HOT, 7, StorageTier.WARM, 90, StorageTier.ARCHIVE));
        tieringRules.put(StorageStrategy.DataClassification.TOURISM_VIDEO, 
            new TieringRule(StorageTier.HOT, 15, StorageTier.WARM, 90, StorageTier.ARCHIVE));
        tieringRules.put(StorageStrategy.DataClassification.TOURISM_IMAGE, 
            new TieringRule(StorageTier.HOT, 30, StorageTier.WARM, 180, StorageTier.COLD));
        tieringRules.put(StorageStrategy.DataClassification.IOT_SENSOR, 
            new TieringRule(StorageTier.HOT, 3, StorageTier.WARM, 30, StorageTier.ARCHIVE));
        tieringRules.put(StorageStrategy.DataClassification.IOT_LOG, 
            new TieringRule(StorageTier.HOT, 7, StorageTier.WARM, 60, StorageTier.ARCHIVE));
        tieringRules.put(StorageStrategy.DataClassification.GENERAL, 
            new TieringRule(StorageTier.HOT, 30, StorageTier.WARM, 180, StorageTier.COLD));
    }

    public void initialize(ObjectStorageConfig objectStoreConfig, 
                           String localStorageRoot,
                           FileStorageService fileStorageService) {
        
        LocalFileStorageStrategy localStrategy = new LocalFileStorageStrategy(
            localStorageRoot, fileStorageService);
        tieredStorages.put(StorageTier.HOT, localStrategy);
        tieredStorages.put(StorageTier.WARM, localStrategy);
        
        if (objectStoreConfig != null) {
            try {
                ObjectStorageService objectStrategy = ObjectStorageService.getInstance(objectStoreConfig);
                tieredStorages.put(StorageTier.COLD, objectStrategy);
                tieredStorages.put(StorageTier.ARCHIVE, objectStrategy);
                logger.info("对象存储已初始化，用于COLD和ARCHIVE层级");
            } catch (Exception e) {
                logger.warn("对象存储初始化失败，将使用本地存储作为降级方案: " + e.getMessage());
                tieredStorages.put(StorageTier.COLD, localStrategy);
                tieredStorages.put(StorageTier.ARCHIVE, localStrategy);
            }
        } else {
            tieredStorages.put(StorageTier.COLD, localStrategy);
            tieredStorages.put(StorageTier.ARCHIVE, localStrategy);
        }
        
        defaultStrategy = tieredStorages.get(defaultTier);
        logger.info("统一存储管理器初始化成功，默认层级: " + defaultTier);
    }

    public String uploadFile(String localPath, String objectKey, 
                              StorageStrategy.DataClassification classification) throws Exception {
        TieringRule rule = tieringRules.getOrDefault(classification, 
            tieringRules.get(StorageStrategy.DataClassification.GENERAL));
        
        StorageStrategy strategy = tieredStorages.get(rule.initialTier);
        String result = strategy.uploadFile(localPath, objectKey);
        
        ObjectMetadata metadata = new ObjectMetadata(
            objectKey,
            classification,
            rule.initialTier,
            System.currentTimeMillis(),
            new File(localPath).length()
        );
        objectMetadata.put(objectKey, metadata);
        
        totalUploads.incrementAndGet();
        
        logger.info("文件上传成功: object=" + objectKey + 
            ", classification=" + classification + 
            ", tier=" + rule.initialTier);
        
        return result;
    }

    public String uploadStream(InputStream inputStream, String objectKey, long size,
                                StorageStrategy.DataClassification classification) throws Exception {
        TieringRule rule = tieringRules.getOrDefault(classification,
            tieringRules.get(StorageStrategy.DataClassification.GENERAL));
        
        StorageStrategy strategy = tieredStorages.get(rule.initialTier);
        String result = strategy.uploadStream(inputStream, objectKey, size);
        
        ObjectMetadata metadata = new ObjectMetadata(
            objectKey,
            classification,
            rule.initialTier,
            System.currentTimeMillis(),
            size
        );
        objectMetadata.put(objectKey, metadata);
        
        totalUploads.incrementAndGet();
        
        return result;
    }

    public String uploadBytes(byte[] data, String objectKey,
                               StorageStrategy.DataClassification classification) throws Exception {
        return uploadStream(new java.io.ByteArrayInputStream(data), objectKey, data.length, classification);
    }

    public void downloadFile(String objectKey, String localPath) throws Exception {
        ObjectMetadata metadata = objectMetadata.get(objectKey);
        if (metadata == null) {
            metadata = findMetadata(objectKey);
        }
        
        if (metadata != null) {
            StorageStrategy strategy = tieredStorages.get(metadata.currentTier);
            strategy.downloadFile(objectKey, localPath);
            metadata.lastAccessTime = System.currentTimeMillis();
            totalDownloads.incrementAndGet();
        } else {
            defaultStrategy.downloadFile(objectKey, localPath);
            totalDownloads.incrementAndGet();
        }
    }

    public InputStream downloadStream(String objectKey) throws Exception {
        ObjectMetadata metadata = objectMetadata.get(objectKey);
        if (metadata == null) {
            metadata = findMetadata(objectKey);
        }
        
        if (metadata != null) {
            StorageStrategy strategy = tieredStorages.get(metadata.currentTier);
            InputStream stream = strategy.downloadStream(objectKey);
            metadata.lastAccessTime = System.currentTimeMillis();
            totalDownloads.incrementAndGet();
            return stream;
        } else {
            totalDownloads.incrementAndGet();
            return defaultStrategy.downloadStream(objectKey);
        }
    }

    public byte[] downloadBytes(String objectKey) throws Exception {
        ObjectMetadata metadata = objectMetadata.get(objectKey);
        if (metadata == null) {
            metadata = findMetadata(objectKey);
        }
        
        if (metadata != null) {
            StorageStrategy strategy = tieredStorages.get(metadata.currentTier);
            byte[] data = strategy.downloadBytes(objectKey);
            metadata.lastAccessTime = System.currentTimeMillis();
            totalDownloads.incrementAndGet();
            return data;
        } else {
            totalDownloads.incrementAndGet();
            return defaultStrategy.downloadBytes(objectKey);
        }
    }

    public boolean exists(String objectKey) throws Exception {
        if (objectMetadata.containsKey(objectKey)) {
            ObjectMetadata metadata = objectMetadata.get(objectKey);
            StorageStrategy strategy = tieredStorages.get(metadata.currentTier);
            return strategy.exists(objectKey);
        }
        
        for (StorageStrategy strategy : tieredStorages.values()) {
            if (strategy.exists(objectKey)) {
                return true;
            }
        }
        
        return false;
    }

    public void deleteObject(String objectKey) throws Exception {
        ObjectMetadata metadata = objectMetadata.get(objectKey);
        if (metadata != null) {
            StorageStrategy strategy = tieredStorages.get(metadata.currentTier);
            strategy.deleteObject(objectKey);
            objectMetadata.remove(objectKey);
        } else {
            for (StorageStrategy strategy : tieredStorages.values()) {
                if (strategy.exists(objectKey)) {
                    strategy.deleteObject(objectKey);
                    break;
                }
            }
        }
    }

    public void migrateObject(String objectKey, StorageTier targetTier) throws Exception {
        ObjectMetadata metadata = objectMetadata.get(objectKey);
        if (metadata == null) {
            throw new IllegalArgumentException("对象元数据不存在: " + objectKey);
        }
        
        if (metadata.currentTier == targetTier) {
            return;
        }
        
        StorageStrategy sourceStrategy = tieredStorages.get(metadata.currentTier);
        StorageStrategy targetStrategy = tieredStorages.get(targetTier);
        
        if (sourceStrategy == targetStrategy) {
            metadata.currentTier = targetTier;
            return;
        }
        
        logger.info("开始迁移对象: object=" + objectKey + 
            ", from=" + metadata.currentTier + 
            ", to=" + targetTier);
        
        try (InputStream is = sourceStrategy.downloadStream(objectKey)) {
            StorageStrategy.ObjectInfo info = sourceStrategy.getObjectInfo(objectKey);
            targetStrategy.uploadStream(is, objectKey, info.getSize());
        }
        
        sourceStrategy.deleteObject(objectKey);
        
        metadata.currentTier = targetTier;
        metadata.lastMigrationTime = System.currentTimeMillis();
        metadata.migrationCount++;
        
        totalMigrations.incrementAndGet();
        
        logger.info("对象迁移完成: object=" + objectKey + ", targetTier=" + targetTier);
    }

    public void runTieringPolicies() {
        logger.info("开始执行分级存储策略...");
        
        long now = System.currentTimeMillis();
        int migratedCount = 0;
        
        for (Map.Entry<String, ObjectMetadata> entry : objectMetadata.entrySet()) {
            String objectKey = entry.getKey();
            ObjectMetadata metadata = entry.getValue();
            
            TieringRule rule = tieringRules.getOrDefault(metadata.classification,
                tieringRules.get(StorageStrategy.DataClassification.GENERAL));
            
            long ageInDays = (now - metadata.createTime) / (24 * 60 * 60 * 1000L);
            
            try {
                if (ageInDays > rule.coldThresholdDays && 
                    metadata.currentTier == StorageTier.WARM) {
                    migrateObject(objectKey, rule.coldTier);
                    migratedCount++;
                } else if (ageInDays > rule.warmThresholdDays && 
                           metadata.currentTier == StorageTier.HOT) {
                    migrateObject(objectKey, StorageTier.WARM);
                    migratedCount++;
                }
            } catch (Exception e) {
                logger.error("分级迁移失败: object=" + objectKey, e);
            }
        }
        
        logger.info("分级存储策略执行完成，迁移对象数: " + migratedCount);
    }

    private ObjectMetadata findMetadata(String objectKey) throws Exception {
        for (Map.Entry<StorageTier, StorageStrategy> entry : tieredStorages.entrySet()) {
            if (entry.getValue().exists(objectKey)) {
                StorageStrategy.ObjectInfo info = entry.getValue().getObjectInfo(objectKey);
                ObjectMetadata metadata = new ObjectMetadata(
                    objectKey,
                    StorageStrategy.DataClassification.GENERAL,
                    entry.getKey(),
                    info.getLastModified(),
                    info.getSize()
                );
                objectMetadata.put(objectKey, metadata);
                return metadata;
            }
        }
        return null;
    }

    public StorageStrategy getStrategyByTier(StorageTier tier) {
        return tieredStorages.get(tier);
    }

    public StorageStrategy getDefaultStrategy() {
        return defaultStrategy;
    }

    public void setDefaultTier(StorageTier tier) {
        this.defaultTier = tier;
        this.defaultStrategy = tieredStorages.get(tier);
    }

    public long getTotalUploads() {
        return totalUploads.get();
    }

    public long getTotalDownloads() {
        return totalDownloads.get();
    }

    public long getTotalMigrations() {
        return totalMigrations.get();
    }

    public int getManagedObjectCount() {
        return objectMetadata.size();
    }

    public Map<StorageTier, Integer> getTierDistribution() {
        Map<StorageTier, Integer> distribution = new HashMap<>();
        for (ObjectMetadata metadata : objectMetadata.values()) {
            distribution.merge(metadata.currentTier, 1, Integer::sum);
        }
        return distribution;
    }

    public void shutdown() {
        for (StorageStrategy strategy : tieredStorages.values()) {
            strategy.shutdown();
        }
        tieredStorages.clear();
        objectMetadata.clear();
        instance = null;
        logger.info("统一存储管理器已关闭");
    }

    public static class TieringRule {
        final StorageTier initialTier;
        final int warmThresholdDays;
        final StorageTier warmTier;
        final int coldThresholdDays;
        final StorageTier coldTier;
        
        public TieringRule(StorageTier initialTier, int warmThresholdDays, StorageTier warmTier,
                          int coldThresholdDays, StorageTier coldTier) {
            this.initialTier = initialTier;
            this.warmThresholdDays = warmThresholdDays;
            this.warmTier = warmTier;
            this.coldThresholdDays = coldThresholdDays;
            this.coldTier = coldTier;
        }
    }

    private static class ObjectMetadata {
        final String objectKey;
        final StorageStrategy.DataClassification classification;
        StorageTier currentTier;
        final long createTime;
        final long size;
        long lastAccessTime;
        long lastMigrationTime;
        int migrationCount;
        
        ObjectMetadata(String objectKey, StorageStrategy.DataClassification classification,
                      StorageTier currentTier, long createTime, long size) {
            this.objectKey = objectKey;
            this.classification = classification;
            this.currentTier = currentTier;
            this.createTime = createTime;
            this.size = size;
            this.lastAccessTime = createTime;
            this.lastMigrationTime = createTime;
            this.migrationCount = 0;
        }
    }
}
