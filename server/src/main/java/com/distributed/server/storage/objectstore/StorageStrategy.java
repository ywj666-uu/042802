package com.distributed.server.storage.objectstore;

import java.io.InputStream;
import java.util.List;
import java.util.Map;

public interface StorageStrategy {
    
    String getStrategyName();
    
    String uploadFile(String localPath, String objectKey) throws Exception;
    
    String uploadStream(InputStream inputStream, String objectKey, long size) throws Exception;
    
    String uploadBytes(byte[] data, String objectKey) throws Exception;
    
    void downloadFile(String objectKey, String localPath) throws Exception;
    
    InputStream downloadStream(String objectKey) throws Exception;
    
    byte[] downloadBytes(String objectKey) throws Exception;
    
    boolean exists(String objectKey) throws Exception;
    
    void deleteObject(String objectKey) throws Exception;
    
    List<String> listObjects(String prefix) throws Exception;
    
    ObjectInfo getObjectInfo(String objectKey) throws Exception;
    
    String generatePresignedUrl(String objectKey, int expirationSeconds) throws Exception;
    
    long getTotalUploads();
    
    long getTotalDownloads();
    
    long getTotalBytesUploaded();
    
    long getTotalBytesDownloaded();
    
    void shutdown();
    
    class ObjectInfo {
        private final String objectKey;
        private final long size;
        private final String contentType;
        private final String etag;
        private final long lastModified;
        private final Map<String, String> metadata;
        
        public ObjectInfo(String objectKey, long size, String contentType, 
                          String etag, long lastModified, Map<String, String> metadata) {
            this.objectKey = objectKey;
            this.size = size;
            this.contentType = contentType;
            this.etag = etag;
            this.lastModified = lastModified;
            this.metadata = metadata;
        }
        
        public String getObjectKey() {
            return objectKey;
        }
        
        public long getSize() {
            return size;
        }
        
        public String getContentType() {
            return contentType;
        }
        
        public String getEtag() {
            return etag;
        }
        
        public long getLastModified() {
            return lastModified;
        }
        
        public Map<String, String> getMetadata() {
            return metadata;
        }
    }
    
    enum StorageTier {
        HOT("热数据 - 频繁访问"),
        WARM("温数据 - 偶尔访问"),
        COLD("冷数据 - 不常访问"),
        ARCHIVE("归档数据 - 几乎不访问");
        
        private final String description;
        
        StorageTier(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }
    
    enum DataClassification {
        AUTO_CAD("汽车CAD图纸"),
        AUTO_MODEL("汽车3D模型"),
        AUTO_LOG("汽车生产日志"),
        TOURISM_VIDEO("旅游视频"),
        TOURISM_IMAGE("旅游图片"),
        IOT_SENSOR("物联网传感器数据"),
        IOT_LOG("物联网设备日志"),
        GENERAL("通用数据");
        
        private final String description;
        
        DataClassification(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }
}
