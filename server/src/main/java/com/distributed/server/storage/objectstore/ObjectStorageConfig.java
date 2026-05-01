package com.distributed.server.storage.objectstore;

import java.io.Serializable;
import java.time.ZonedDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ObjectStorageConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String endpoint = "http://localhost:9000";
    private String accessKey = "minioadmin";
    private String secretKey = "minioadmin";
    private String defaultBucket = "file-sharing";
    private boolean useSSL = false;
    private int connectionTimeout = 30000;
    private int writeTimeout = 0;
    private int readTimeout = 0;
    
    private String region = "";
    private int partSize = 10 * 1024 * 1024;
    private boolean enableMultipart = true;
    private int multipartThreshold = 16 * 1024 * 1024;
    
    private boolean enableCache = true;
    private int cacheTtlMinutes = 60;
    private int maxCacheSize = 100;
    
    private boolean enableVersioning = false;
    private boolean enableLifecycle = false;
    private int lifecycleDays = 365;
    
    private Map<String, String> customHeaders = new ConcurrentHashMap<>();
    private Map<String, String> bucketPolicies = new ConcurrentHashMap<>();

    public ObjectStorageConfig() {
    }

    public ObjectStorageConfig(String endpoint, String accessKey, String secretKey) {
        this.endpoint = endpoint;
        this.accessKey = accessKey;
        this.secretKey = secretKey;
    }

    public static ObjectStorageConfig createDefault() {
        return new ObjectStorageConfig();
    }

    public static ObjectStorageConfig createForAutoIndustry() {
        ObjectStorageConfig config = new ObjectStorageConfig();
        config.setDefaultBucket("auto-industry");
        config.setPartSize(20 * 1024 * 1024);
        config.setMultipartThreshold(100 * 1024 * 1024);
        config.setEnableMultipart(true);
        config.setEnableCache(true);
        config.setCacheTtlMinutes(120);
        config.setMaxCacheSize(200);
        return config;
    }

    public static ObjectStorageConfig createForTourism() {
        ObjectStorageConfig config = new ObjectStorageConfig();
        config.setDefaultBucket("tourism-data");
        config.setPartSize(5 * 1024 * 1024);
        config.setMultipartThreshold(50 * 1024 * 1024);
        config.setEnableVersioning(true);
        config.setEnableLifecycle(true);
        config.setLifecycleDays(90);
        return config;
    }

    public static ObjectStorageConfig createForIot() {
        ObjectStorageConfig config = new ObjectStorageConfig();
        config.setDefaultBucket("iot-data");
        config.setPartSize(1 * 1024 * 1024);
        config.setMultipartThreshold(10 * 1024 * 1024);
        config.setEnableCache(false);
        return config;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }

    public String getAccessKey() {
        return accessKey;
    }

    public void setAccessKey(String accessKey) {
        this.accessKey = accessKey;
    }

    public String getSecretKey() {
        return secretKey;
    }

    public void setSecretKey(String secretKey) {
        this.secretKey = secretKey;
    }

    public String getDefaultBucket() {
        return defaultBucket;
    }

    public void setDefaultBucket(String defaultBucket) {
        this.defaultBucket = defaultBucket;
    }

    public boolean isUseSSL() {
        return useSSL;
    }

    public void setUseSSL(boolean useSSL) {
        this.useSSL = useSSL;
    }

    public int getConnectionTimeout() {
        return connectionTimeout;
    }

    public void setConnectionTimeout(int connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
    }

    public int getWriteTimeout() {
        return writeTimeout;
    }

    public void setWriteTimeout(int writeTimeout) {
        this.writeTimeout = writeTimeout;
    }

    public int getReadTimeout() {
        return readTimeout;
    }

    public void setReadTimeout(int readTimeout) {
        this.readTimeout = readTimeout;
    }

    public String getRegion() {
        return region;
    }

    public void setRegion(String region) {
        this.region = region;
    }

    public int getPartSize() {
        return partSize;
    }

    public void setPartSize(int partSize) {
        this.partSize = partSize;
    }

    public boolean isEnableMultipart() {
        return enableMultipart;
    }

    public void setEnableMultipart(boolean enableMultipart) {
        this.enableMultipart = enableMultipart;
    }

    public int getMultipartThreshold() {
        return multipartThreshold;
    }

    public void setMultipartThreshold(int multipartThreshold) {
        this.multipartThreshold = multipartThreshold;
    }

    public boolean isEnableCache() {
        return enableCache;
    }

    public void setEnableCache(boolean enableCache) {
        this.enableCache = enableCache;
    }

    public int getCacheTtlMinutes() {
        return cacheTtlMinutes;
    }

    public void setCacheTtlMinutes(int cacheTtlMinutes) {
        this.cacheTtlMinutes = cacheTtlMinutes;
    }

    public int getMaxCacheSize() {
        return maxCacheSize;
    }

    public void setMaxCacheSize(int maxCacheSize) {
        this.maxCacheSize = maxCacheSize;
    }

    public boolean isEnableVersioning() {
        return enableVersioning;
    }

    public void setEnableVersioning(boolean enableVersioning) {
        this.enableVersioning = enableVersioning;
    }

    public boolean isEnableLifecycle() {
        return enableLifecycle;
    }

    public void setEnableLifecycle(boolean enableLifecycle) {
        this.enableLifecycle = enableLifecycle;
    }

    public int getLifecycleDays() {
        return lifecycleDays;
    }

    public void setLifecycleDays(int lifecycleDays) {
        this.lifecycleDays = lifecycleDays;
    }

    public Map<String, String> getCustomHeaders() {
        return customHeaders;
    }

    public void setCustomHeaders(Map<String, String> customHeaders) {
        this.customHeaders = customHeaders;
    }

    public Map<String, String> getBucketPolicies() {
        return bucketPolicies;
    }

    public void setBucketPolicies(Map<String, String> bucketPolicies) {
        this.bucketPolicies = bucketPolicies;
    }

    public void addCustomHeader(String key, String value) {
        customHeaders.put(key, value);
    }

    public void addBucketPolicy(String bucket, String policy) {
        bucketPolicies.put(bucket, policy);
    }

    public static class StorageTier {
        public static final String HOT = "hot";
        public static final String WARM = "warm";
        public static final String COLD = "cold";
        public static final String ARCHIVE = "archive";
    }

    public static class DataClassification {
        public static final String AUTO_CAD = "auto-cad";
        public static final String AUTO_MODEL = "auto-model";
        public static final String AUTO_LOG = "auto-log";
        public static final String TOURISM_VIDEO = "tourism-video";
        public static final String TOURISM_IMAGE = "tourism-image";
        public static final String IOT_SENSOR = "iot-sensor";
        public static final String IOT_LOG = "iot-log";
        public static final String GENERAL = "general";
    }

    public static class BucketConfig {
        private final String bucketName;
        private final String tier;
        private final String classification;
        private final int retentionDays;
        private final boolean versioning;
        private final boolean encryption;

        public BucketConfig(String bucketName, String tier, String classification,
                            int retentionDays, boolean versioning, boolean encryption) {
            this.bucketName = bucketName;
            this.tier = tier;
            this.classification = classification;
            this.retentionDays = retentionDays;
            this.versioning = versioning;
            this.encryption = encryption;
        }

        public String getBucketName() {
            return bucketName;
        }

        public String getTier() {
            return tier;
        }

        public String getClassification() {
            return classification;
        }

        public int getRetentionDays() {
            return retentionDays;
        }

        public boolean isVersioning() {
            return versioning;
        }

        public boolean isEncryption() {
            return encryption;
        }
    }
}
