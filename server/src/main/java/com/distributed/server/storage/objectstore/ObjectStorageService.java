package com.distributed.server.storage.objectstore;

import io.minio.*;
import io.minio.http.Method;
import io.minio.messages.Bucket;
import io.minio.messages.Item;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class ObjectStorageService implements StorageStrategy {
    private static final Logger logger = LogManager.getLogger(ObjectStorageService.class);
    
    private static volatile ObjectStorageService instance;
    
    private final ObjectStorageConfig config;
    private MinioClient minioClient;
    private boolean initialized = false;
    
    private final Map<String, ObjectCacheEntry> objectCache = new ConcurrentHashMap<>();
    private final ReadWriteLock cacheLock = new ReentrantReadWriteLock();
    
    private final AtomicLong totalUploads = new AtomicLong(0);
    private final AtomicLong totalDownloads = new AtomicLong(0);
    private final AtomicLong totalBytesUploaded = new AtomicLong(0);
    private final AtomicLong totalBytesDownloaded = new AtomicLong(0);
    private final AtomicLong cacheHits = new AtomicLong(0);
    private final AtomicLong cacheMisses = new AtomicLong(0);

    private ObjectStorageService(ObjectStorageConfig config) {
        this.config = config;
        initialize();
    }

    public static synchronized ObjectStorageService getInstance(ObjectStorageConfig config) {
        if (instance == null) {
            instance = new ObjectStorageService(config);
        }
        return instance;
    }

    public static ObjectStorageService getInstance() {
        if (instance == null) {
            throw new IllegalStateException("ObjectStorageService not initialized. Call getInstance(config) first.");
        }
        return instance;
    }

    public static boolean isInitialized() {
        return instance != null && instance.initialized;
    }

    @Override
    public String getStrategyName() {
        return "MinIOObjectStorage";
    }

    private synchronized void initialize() {
        try {
            minioClient = MinioClient.builder()
                .endpoint(config.getEndpoint())
                .credentials(config.getAccessKey(), config.getSecretKey())
                .build();
            
            ensureBucketExists(config.getDefaultBucket());
            
            if (config.isEnableLifecycle()) {
                setupLifecyclePolicy(config.getDefaultBucket(), config.getLifecycleDays());
            }
            
            initialized = true;
            logger.info("对象存储服务初始化成功: endpoint=" + config.getEndpoint() + 
                ", bucket=" + config.getDefaultBucket());
            
        } catch (Exception e) {
            logger.error("对象存储服务初始化失败", e);
            throw new RuntimeException("对象存储服务初始化失败: " + e.getMessage(), e);
        }
    }

    private void ensureBucketExists(String bucketName) throws Exception {
        boolean exists = minioClient.bucketExists(BucketExistsArgs.builder()
            .bucket(bucketName)
            .build());
        
        if (!exists) {
            minioClient.makeBucket(MakeBucketArgs.builder()
                .bucket(bucketName)
                .build());
            logger.info("创建存储桶成功: " + bucketName);
        }
    }

    private void setupLifecyclePolicy(String bucketName, int days) throws Exception {
        logger.info("生命周期策略设置跳过（API兼容性）: bucket=" + bucketName + ", days=" + days);
    }

    public String uploadFile(String localFilePath, String objectKey) throws Exception {
        return uploadFile(localFilePath, objectKey, config.getDefaultBucket());
    }

    public String uploadFile(String localFilePath, String objectKey, String bucketName) throws Exception {
        File file = new File(localFilePath);
        if (!file.exists() || !file.isFile()) {
            throw new FileNotFoundException("文件不存在: " + localFilePath);
        }
        
        ensureBucketExists(bucketName);
        
        String contentType = detectContentType(localFilePath);
        long fileSize = file.length();
        
        try (InputStream is = new FileInputStream(file)) {
            minioClient.putObject(PutObjectArgs.builder()
                .bucket(bucketName)
                .object(objectKey)
                .stream(is, fileSize, config.getPartSize())
                .contentType(contentType)
                .build());
        }
        
        totalUploads.incrementAndGet();
        totalBytesUploaded.addAndGet(fileSize);
        
        logger.info("文件上传成功: bucket=" + bucketName + 
            ", object=" + objectKey + 
            ", size=" + fileSize);
        
        return objectKey;
    }

    public String uploadStream(InputStream inputStream, String objectKey, long size) throws Exception {
        return uploadStream(inputStream, objectKey, size, config.getDefaultBucket());
    }

    public String uploadStream(InputStream inputStream, String objectKey, long size, 
                               String bucketName) throws Exception {
        ensureBucketExists(bucketName);
        
        String contentType = detectContentType(objectKey);
        
        minioClient.putObject(PutObjectArgs.builder()
            .bucket(bucketName)
            .object(objectKey)
            .stream(inputStream, size, config.getPartSize())
            .contentType(contentType)
            .build());
        
        totalUploads.incrementAndGet();
        totalBytesUploaded.addAndGet(size);
        
        logger.debug("流上传成功: bucket=" + bucketName + 
            ", object=" + objectKey + 
            ", size=" + size);
        
        return objectKey;
    }

    public String uploadBytes(byte[] data, String objectKey) throws Exception {
        return uploadBytes(data, objectKey, config.getDefaultBucket());
    }

    public String uploadBytes(byte[] data, String objectKey, String bucketName) throws Exception {
        ensureBucketExists(bucketName);
        
        String contentType = detectContentType(objectKey);
        
        try (ByteArrayInputStream bis = new ByteArrayInputStream(data)) {
            minioClient.putObject(PutObjectArgs.builder()
                .bucket(bucketName)
                .object(objectKey)
                .stream(bis, data.length, -1)
                .contentType(contentType)
                .build());
        }
        
        totalUploads.incrementAndGet();
        totalBytesUploaded.addAndGet(data.length);
        
        logger.debug("字节数组上传成功: bucket=" + bucketName + 
            ", object=" + objectKey + 
            ", size=" + data.length);
        
        return objectKey;
    }

    public void downloadFile(String objectKey, String localFilePath) throws Exception {
        downloadFile(objectKey, localFilePath, config.getDefaultBucket());
    }

    public void downloadFile(String objectKey, String localFilePath, String bucketName) throws Exception {
        if (config.isEnableCache()) {
            ObjectCacheEntry cached = getFromCache(bucketName, objectKey);
            if (cached != null) {
                Files.write(Paths.get(localFilePath), cached.data);
                cacheHits.incrementAndGet();
                logger.debug("从缓存读取: object=" + objectKey);
                return;
            }
            cacheMisses.incrementAndGet();
        }
        
        File parentDir = new File(localFilePath).getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            parentDir.mkdirs();
        }
        
        minioClient.downloadObject(DownloadObjectArgs.builder()
            .bucket(bucketName)
            .object(objectKey)
            .filename(localFilePath)
            .build());
        
        totalDownloads.incrementAndGet();
        File downloadedFile = new File(localFilePath);
        if (downloadedFile.exists()) {
            totalBytesDownloaded.addAndGet(downloadedFile.length());
        }
        
        logger.info("文件下载成功: bucket=" + bucketName + 
            ", object=" + objectKey + 
            ", localPath=" + localFilePath);
    }

    public InputStream downloadStream(String objectKey) throws Exception {
        return downloadStream(objectKey, config.getDefaultBucket());
    }

    public InputStream downloadStream(String objectKey, String bucketName) throws Exception {
        GetObjectResponse response = minioClient.getObject(GetObjectArgs.builder()
            .bucket(bucketName)
            .object(objectKey)
            .build());
        
        totalDownloads.incrementAndGet();
        logger.debug("流下载成功: bucket=" + bucketName + ", object=" + objectKey);
        
        return response;
    }

    public byte[] downloadBytes(String objectKey) throws Exception {
        return downloadBytes(objectKey, config.getDefaultBucket());
    }

    public byte[] downloadBytes(String objectKey, String bucketName) throws Exception {
        if (config.isEnableCache()) {
            ObjectCacheEntry cached = getFromCache(bucketName, objectKey);
            if (cached != null) {
                cacheHits.incrementAndGet();
                return cached.data;
            }
            cacheMisses.incrementAndGet();
        }
        
        try (InputStream is = downloadStream(objectKey, bucketName)) {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            byte[] buffer = new byte[8192];
            int read;
            while ((read = is.read(buffer)) != -1) {
                bos.write(buffer, 0, read);
            }
            byte[] data = bos.toByteArray();
            
            if (config.isEnableCache() && data.length <= 64 * 1024 * 1024) {
                addToCache(bucketName, objectKey, data);
            }
            
            totalBytesDownloaded.addAndGet(data.length);
            return data;
        }
    }

    public boolean exists(String objectKey) throws Exception {
        return exists(objectKey, config.getDefaultBucket());
    }

    public boolean exists(String objectKey, String bucketName) throws Exception {
        try {
            minioClient.statObject(StatObjectArgs.builder()
                .bucket(bucketName)
                .object(objectKey)
                .build());
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public StorageStrategy.ObjectInfo getObjectInfo(String objectKey) throws Exception {
        return getObjectInfo(objectKey, config.getDefaultBucket());
    }

    public StorageStrategy.ObjectInfo getObjectInfo(String objectKey, String bucketName) throws Exception {
        StatObjectResponse response = minioClient.statObject(StatObjectArgs.builder()
            .bucket(bucketName)
            .object(objectKey)
            .build());
        
        return new StorageStrategy.ObjectInfo(
            objectKey,
            response.size(),
            response.contentType(),
            response.etag(),
            response.lastModified() != null ? response.lastModified().toEpochSecond() * 1000 : System.currentTimeMillis(),
            response.userMetadata()
        );
    }

    public void deleteObject(String objectKey) throws Exception {
        deleteObject(objectKey, config.getDefaultBucket());
    }

    public void deleteObject(String objectKey, String bucketName) throws Exception {
        minioClient.removeObject(RemoveObjectArgs.builder()
            .bucket(bucketName)
            .object(objectKey)
            .build());
        
        removeFromCache(bucketName, objectKey);
        logger.info("对象已删除: bucket=" + bucketName + ", object=" + objectKey);
    }

    public List<String> listObjects(String prefix) throws Exception {
        return listObjects(prefix, config.getDefaultBucket());
    }

    public List<String> listObjects(String prefix, String bucketName) throws Exception {
        List<String> objects = new ArrayList<>();
        
        Iterable<Result<Item>> results = minioClient.listObjects(ListObjectsArgs.builder()
            .bucket(bucketName)
            .prefix(prefix)
            .build());
        
        for (Result<Item> result : results) {
            Item item = result.get();
            objects.add(item.objectName());
        }
        
        return objects;
    }

    public String generatePresignedUrl(String objectKey, int expirationSeconds) throws Exception {
        return generatePresignedUrl(objectKey, expirationSeconds, config.getDefaultBucket());
    }

    public String generatePresignedUrl(String objectKey, int expirationSeconds, 
                                        String bucketName) throws Exception {
        String url = minioClient.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder()
            .method(Method.GET)
            .bucket(bucketName)
            .object(objectKey)
            .expiry(expirationSeconds, TimeUnit.SECONDS)
            .build());
        
        logger.debug("生成预签名URL: object=" + objectKey + ", expiration=" + expirationSeconds + "s");
        return url;
    }

    public String generateUploadUrl(String objectKey, int expirationSeconds) throws Exception {
        return generateUploadUrl(objectKey, expirationSeconds, config.getDefaultBucket());
    }

    public String generateUploadUrl(String objectKey, int expirationSeconds,
                                      String bucketName) throws Exception {
        String url = minioClient.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder()
            .method(Method.PUT)
            .bucket(bucketName)
            .object(objectKey)
            .expiry(expirationSeconds, TimeUnit.SECONDS)
            .build());
        
        logger.debug("生成上传URL: object=" + objectKey);
        return url;
    }

    public void createBucket(String bucketName) throws Exception {
        ensureBucketExists(bucketName);
    }

    public List<String> listBuckets() throws Exception {
        List<Bucket> buckets = minioClient.listBuckets();
        List<String> bucketNames = new ArrayList<>();
        for (Bucket bucket : buckets) {
            bucketNames.add(bucket.name());
        }
        return bucketNames;
    }

    public String generateObjectKey(String userId, String fileName, String classification) {
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy/MM/dd");
        String datePath = LocalDateTime.now(ZoneId.systemDefault()).format(formatter);
        
        String classificationPath = classification != null ? classification + "/" : "";
        
        String uniqueId = UUID.randomUUID().toString().replace("-", "");
        String extension = getFileExtension(fileName);
        
        return classificationPath + userId + "/" + datePath + "/" + uniqueId + extension;
    }

    public String generateObjectKeyForAutoIndustry(String userId, String fileName, String modelType) {
        String classification = ObjectStorageConfig.DataClassification.AUTO_CAD;
        if (modelType != null) {
            if (modelType.toLowerCase().contains("model") || modelType.toLowerCase().contains("3d")) {
                classification = ObjectStorageConfig.DataClassification.AUTO_MODEL;
            } else if (modelType.toLowerCase().contains("log")) {
                classification = ObjectStorageConfig.DataClassification.AUTO_LOG;
            }
        }
        return generateObjectKey(userId, fileName, classification);
    }

    public String generateObjectKeyForTourism(String userId, String fileName, String contentType) {
        String classification = ObjectStorageConfig.DataClassification.TOURISM_IMAGE;
        if (contentType != null) {
            if (contentType.startsWith("video/")) {
                classification = ObjectStorageConfig.DataClassification.TOURISM_VIDEO;
            }
        }
        return generateObjectKey(userId, fileName, classification);
    }

    public String generateObjectKeyForIot(String userId, String deviceId, String dataType) {
        String classification = ObjectStorageConfig.DataClassification.IOT_SENSOR;
        if (dataType != null && dataType.toLowerCase().contains("log")) {
            classification = ObjectStorageConfig.DataClassification.IOT_LOG;
        }
        
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy/MM/dd/HH");
        String timePath = LocalDateTime.now(ZoneId.systemDefault()).format(formatter);
        String uniqueId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        
        return classification + "/" + userId + "/" + deviceId + "/" + timePath + "/" + uniqueId + ".dat";
    }

    private String detectContentType(String fileName) {
        String extension = getFileExtension(fileName).toLowerCase();
        
        Map<String, String> typeMap = new HashMap<>();
        typeMap.put(".txt", "text/plain");
        typeMap.put(".html", "text/html");
        typeMap.put(".htm", "text/html");
        typeMap.put(".css", "text/css");
        typeMap.put(".js", "application/javascript");
        typeMap.put(".json", "application/json");
        typeMap.put(".xml", "application/xml");
        typeMap.put(".pdf", "application/pdf");
        typeMap.put(".zip", "application/zip");
        typeMap.put(".tar", "application/x-tar");
        typeMap.put(".gz", "application/gzip");
        
        typeMap.put(".jpg", "image/jpeg");
        typeMap.put(".jpeg", "image/jpeg");
        typeMap.put(".png", "image/png");
        typeMap.put(".gif", "image/gif");
        typeMap.put(".bmp", "image/bmp");
        typeMap.put(".webp", "image/webp");
        typeMap.put(".svg", "image/svg+xml");
        
        typeMap.put(".mp4", "video/mp4");
        typeMap.put(".avi", "video/x-msvideo");
        typeMap.put(".mkv", "video/x-matroska");
        typeMap.put(".mov", "video/quicktime");
        typeMap.put(".webm", "video/webm");
        
        typeMap.put(".mp3", "audio/mpeg");
        typeMap.put(".wav", "audio/wav");
        typeMap.put(".flac", "audio/flac");
        typeMap.put(".aac", "audio/aac");
        
        typeMap.put(".dwg", "application/acad");
        typeMap.put(".dxf", "application/dxf");
        typeMap.put(".stp", "application/step");
        typeMap.put(".step", "application/step");
        typeMap.put(".igs", "application/iges");
        typeMap.put(".iges", "application/iges");
        typeMap.put(".obj", "application/object");
        typeMap.put(".stl", "model/stl");
        typeMap.put(".fbx", "application/fbx");
        
        typeMap.put(".log", "text/plain");
        typeMap.put(".csv", "text/csv");
        typeMap.put(".parquet", "application/parquet");
        
        return typeMap.getOrDefault(extension, "application/octet-stream");
    }

    private String getFileExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        if (dotIndex > 0 && dotIndex < fileName.length() - 1) {
            return fileName.substring(dotIndex);
        }
        return "";
    }

    private ObjectCacheEntry getFromCache(String bucket, String key) {
        String cacheKey = bucket + ":" + key;
        
        cacheLock.readLock().lock();
        try {
            ObjectCacheEntry entry = objectCache.get(cacheKey);
            if (entry != null) {
                long now = System.currentTimeMillis();
                if (now - entry.timestamp < config.getCacheTtlMinutes() * 60 * 1000L) {
                    return entry;
                } else {
                    objectCache.remove(cacheKey);
                }
            }
            return null;
        } finally {
            cacheLock.readLock().unlock();
        }
    }

    private void addToCache(String bucket, String key, byte[] data) {
        String cacheKey = bucket + ":" + key;
        
        cacheLock.writeLock().lock();
        try {
            if (objectCache.size() >= config.getMaxCacheSize()) {
                evictOldestCache();
            }
            objectCache.put(cacheKey, new ObjectCacheEntry(bucket, key, data));
        } finally {
            cacheLock.writeLock().unlock();
        }
    }

    private void removeFromCache(String bucket, String key) {
        String cacheKey = bucket + ":" + key;
        cacheLock.writeLock().lock();
        try {
            objectCache.remove(cacheKey);
        } finally {
            cacheLock.writeLock().unlock();
        }
    }

    private void evictOldestCache() {
        String oldestKey = null;
        long oldestTime = Long.MAX_VALUE;
        
        for (Map.Entry<String, ObjectCacheEntry> entry : objectCache.entrySet()) {
            if (entry.getValue().timestamp < oldestTime) {
                oldestTime = entry.getValue().timestamp;
                oldestKey = entry.getKey();
            }
        }
        
        if (oldestKey != null) {
            objectCache.remove(oldestKey);
        }
    }

    public void clearCache() {
        cacheLock.writeLock().lock();
        try {
            objectCache.clear();
            cacheHits.set(0);
            cacheMisses.set(0);
            logger.info("对象缓存已清空");
        } finally {
            cacheLock.writeLock().unlock();
        }
    }

    public double getCacheHitRate() {
        long total = cacheHits.get() + cacheMisses.get();
        if (total == 0) {
            return 0.0;
        }
        return (double) cacheHits.get() / total * 100;
    }

    public long getTotalUploads() {
        return totalUploads.get();
    }

    public long getTotalDownloads() {
        return totalDownloads.get();
    }

    public long getTotalBytesUploaded() {
        return totalBytesUploaded.get();
    }

    public long getTotalBytesDownloaded() {
        return totalBytesDownloaded.get();
    }

    public int getCacheSize() {
        return objectCache.size();
    }

    public void shutdown() {
        clearCache();
        initialized = false;
        instance = null;
        logger.info("对象存储服务已关闭");
    }

    private static class ObjectCacheEntry {
        final String bucket;
        final String key;
        final byte[] data;
        final long timestamp;

        ObjectCacheEntry(String bucket, String key, byte[] data) {
            this.bucket = bucket;
            this.key = key;
            this.data = data;
            this.timestamp = System.currentTimeMillis();
        }
    }
}
