package com.distributed.server.edge;

import com.distributed.server.storage.objectstore.StorageStrategy;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

public class DataPipeline implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(DataPipeline.class);
    
    private final String id;
    private String description;
    private EdgeGatewayService.DataSourceType sourceType;
    private final List<DataProcessor> processors = new ArrayList<>();
    
    private StorageStrategy.StorageTier storageTier = StorageStrategy.StorageTier.HOT;
    private StorageStrategy.DataClassification dataClassification = StorageStrategy.DataClassification.GENERAL;
    
    private boolean cacheEnabled = true;
    private String cacheKeyPrefix;
    private int cacheTtlMinutes = 30;
    
    private boolean syncToCloud = true;
    private int syncIntervalMinutes = 5;
    
    private boolean persistToStorage = true;
    private boolean versionTracking = false;
    
    private final Map<String, Object> config = new ConcurrentHashMap<>();
    
    public DataPipeline(String id) {
        this.id = id;
        this.cacheKeyPrefix = "pipeline:" + id;
    }

    public String getId() {
        return id;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public EdgeGatewayService.DataSourceType getSourceType() {
        return sourceType;
    }

    public void setSourceType(EdgeGatewayService.DataSourceType sourceType) {
        this.sourceType = sourceType;
    }

    public List<DataProcessor> getProcessors() {
        return processors;
    }

    public void addProcessor(DataProcessor processor) {
        processors.add(processor);
    }

    public void removeProcessor(DataProcessor processor) {
        processors.remove(processor);
    }

    public StorageStrategy.StorageTier getStorageTier() {
        return storageTier;
    }

    public void setStorageTier(StorageStrategy.StorageTier storageTier) {
        this.storageTier = storageTier;
    }

    public StorageStrategy.DataClassification getDataClassification() {
        return dataClassification;
    }

    public void setDataClassification(StorageStrategy.DataClassification dataClassification) {
        this.dataClassification = dataClassification;
    }

    public boolean isCacheEnabled() {
        return cacheEnabled;
    }

    public void setCacheEnabled(boolean cacheEnabled) {
        this.cacheEnabled = cacheEnabled;
    }

    public String getCacheKeyPrefix() {
        return cacheKeyPrefix;
    }

    public void setCacheKeyPrefix(String cacheKeyPrefix) {
        this.cacheKeyPrefix = cacheKeyPrefix;
    }

    public int getCacheTtlMinutes() {
        return cacheTtlMinutes;
    }

    public void setCacheTtlMinutes(int cacheTtlMinutes) {
        this.cacheTtlMinutes = cacheTtlMinutes;
    }

    public boolean isSyncToCloud() {
        return syncToCloud;
    }

    public void setSyncToCloud(boolean syncToCloud) {
        this.syncToCloud = syncToCloud;
    }

    public int getSyncIntervalMinutes() {
        return syncIntervalMinutes;
    }

    public void setSyncIntervalMinutes(int syncIntervalMinutes) {
        this.syncIntervalMinutes = syncIntervalMinutes;
    }

    public boolean isPersistToStorage() {
        return persistToStorage;
    }

    public void setPersistToStorage(boolean persistToStorage) {
        this.persistToStorage = persistToStorage;
    }

    public boolean isVersionTracking() {
        return versionTracking;
    }

    public void setVersionTracking(boolean versionTracking) {
        this.versionTracking = versionTracking;
    }

    public Map<String, Object> getConfig() {
        return config;
    }

    public void setConfig(String key, Object value) {
        config.put(key, value);
    }

    public Object getConfig(String key) {
        return config.get(key);
    }

    public static class Builder {
        private final String id;
        private String description;
        private EdgeGatewayService.DataSourceType sourceType;
        private final List<DataProcessor> processors = new ArrayList<>();
        private StorageStrategy.StorageTier storageTier = StorageStrategy.StorageTier.HOT;
        private StorageStrategy.DataClassification dataClassification = StorageStrategy.DataClassification.GENERAL;
        private boolean cacheEnabled = true;
        private String cacheKeyPrefix;
        private int cacheTtlMinutes = 30;
        private boolean syncToCloud = true;
        private int syncIntervalMinutes = 5;
        private boolean persistToStorage = true;
        private boolean versionTracking = false;
        
        public Builder(String id) {
            this.id = id;
            this.cacheKeyPrefix = "pipeline:" + id;
        }
        
        public Builder description(String description) {
            this.description = description;
            return this;
        }
        
        public Builder sourceType(EdgeGatewayService.DataSourceType sourceType) {
            this.sourceType = sourceType;
            return this;
        }
        
        public Builder addProcessor(DataProcessor processor) {
            this.processors.add(processor);
            return this;
        }
        
        public Builder storageTier(StorageStrategy.StorageTier tier) {
            this.storageTier = tier;
            return this;
        }
        
        public Builder dataClassification(StorageStrategy.DataClassification classification) {
            this.dataClassification = classification;
            return this;
        }
        
        public Builder cacheEnabled(boolean enabled) {
            this.cacheEnabled = enabled;
            return this;
        }
        
        public Builder cacheKeyPrefix(String prefix) {
            this.cacheKeyPrefix = prefix;
            return this;
        }
        
        public Builder cacheTtlMinutes(int minutes) {
            this.cacheTtlMinutes = minutes;
            return this;
        }
        
        public Builder syncToCloud(boolean sync) {
            this.syncToCloud = sync;
            return this;
        }
        
        public Builder syncIntervalMinutes(int minutes) {
            this.syncIntervalMinutes = minutes;
            return this;
        }
        
        public Builder persistToStorage(boolean persist) {
            this.persistToStorage = persist;
            return this;
        }
        
        public Builder versionTracking(boolean tracking) {
            this.versionTracking = tracking;
            return this;
        }
        
        public DataPipeline build() {
            DataPipeline pipeline = new DataPipeline(id);
            pipeline.setDescription(description);
            pipeline.setSourceType(sourceType);
            for (DataProcessor processor : processors) {
                pipeline.addProcessor(processor);
            }
            pipeline.setStorageTier(storageTier);
            pipeline.setDataClassification(dataClassification);
            pipeline.setCacheEnabled(cacheEnabled);
            pipeline.setCacheKeyPrefix(cacheKeyPrefix);
            pipeline.setCacheTtlMinutes(cacheTtlMinutes);
            pipeline.setSyncToCloud(syncToCloud);
            pipeline.setSyncIntervalMinutes(syncIntervalMinutes);
            pipeline.setPersistToStorage(persistToStorage);
            pipeline.setVersionTracking(versionTracking);
            return pipeline;
        }
    }
}

interface DataProcessor extends Serializable {
    String getName();
    ProcessedData process(ProcessedData input) throws ProcessingException;
}

class DataCompressor implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(DataCompressor.class);
    
    private int compressionLevel = 6;
    private long minSizeToCompress = 1024;
    
    @Override
    public String getName() {
        return "DataCompressor";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        if (input.getProcessedData() == null || input.getProcessedData().length < minSizeToCompress) {
            input.addProcessorResult(getName(), "Skipped (too small)");
            return input;
        }
        
        try {
            byte[] compressed = compress(input.getProcessedData());
            double compressionRatio = (double) compressed.length / input.getProcessedData().length * 100;
            
            input.setProcessedData(compressed);
            input.setProcessedSize(compressed.length);
            input.setCompressed(true);
            input.setCompressionRatio(compressionRatio);
            
            input.addProcessorResult(getName(), 
                String.format("Compressed: %d -> %d (%.1f%%)", 
                    input.getRawData().getData().length, compressed.length, compressionRatio));
            
            logger.trace("数据压缩完成: ratio=" + String.format("%.1f", compressionRatio) + "%");
            
            return input;
        } catch (IOException e) {
            throw new ProcessingException("压缩数据失败: " + e.getMessage(), e);
        }
    }
    
    private byte[] compress(byte[] data) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bos)) {
            gzip.write(data);
        }
        return bos.toByteArray();
    }
    
    public byte[] decompress(byte[] compressed) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = gzip.read(buffer)) > 0) {
                bos.write(buffer, 0, len);
            }
        }
        return bos.toByteArray();
    }
    
    public int getCompressionLevel() {
        return compressionLevel;
    }
    
    public void setCompressionLevel(int compressionLevel) {
        this.compressionLevel = compressionLevel;
    }
    
    public long getMinSizeToCompress() {
        return minSizeToCompress;
    }
    
    public void setMinSizeToCompress(long minSizeToCompress) {
        this.minSizeToCompress = minSizeToCompress;
    }
}

class DataAggregator implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(DataAggregator.class);
    
    private int batchSize = 100;
    private long maxBatchTimeMs = 5000;
    private final List<RawData> batch = new ArrayList<>();
    private long firstBatchTime = 0;
    
    @Override
    public String getName() {
        return "DataAggregator";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        synchronized (batch) {
            batch.add(input.getRawData());
            
            if (firstBatchTime == 0) {
                firstBatchTime = System.currentTimeMillis();
            }
            
            if (batch.size() >= batchSize || 
                (System.currentTimeMillis() - firstBatchTime) >= maxBatchTimeMs) {
                return processBatch(input);
            }
        }
        
        input.addProcessorResult(getName(), "Queued for aggregation");
        return input;
    }
    
    private ProcessedData processBatch(ProcessedData input) throws ProcessingException {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            
            for (RawData data : batch) {
                if (data.getData() != null) {
                    bos.write(data.getData());
                }
            }
            
            byte[] aggregated = bos.toByteArray();
            input.setProcessedData(aggregated);
            input.setProcessedSize(aggregated.length);
            
            input.addProcessorResult(getName(), 
                String.format("Aggregated %d records, total size: %d bytes", 
                    batch.size(), aggregated.length));
            
            logger.debug("数据聚合完成: records=" + batch.size() + 
                ", totalSize=" + aggregated.length);
            
            batch.clear();
            firstBatchTime = 0;
            
            return input;
            
        } catch (Exception e) {
            throw new ProcessingException("聚合数据失败: " + e.getMessage(), e);
        }
    }
    
    public int getBatchSize() {
        return batchSize;
    }
    
    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }
    
    public long getMaxBatchTimeMs() {
        return maxBatchTimeMs;
    }
    
    public void setMaxBatchTimeMs(long maxBatchTimeMs) {
        this.maxBatchTimeMs = maxBatchTimeMs;
    }
}

class AnomalyDetector implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(AnomalyDetector.class);
    
    private double thresholdMultiplier = 3.0;
    private double mean = 0.0;
    private double variance = 0.0;
    private int sampleCount = 0;
    private final List<Anomaly> detectedAnomalies = new ArrayList<>();
    
    @Override
    public String getName() {
        return "AnomalyDetector";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        try {
            byte[] data = input.getProcessedData();
            if (data == null || data.length == 0) {
                input.addProcessorResult(getName(), "No data to analyze");
                return input;
            }
            
            double value = calculateValue(data);
            boolean isAnomaly = detectAnomaly(value);
            
            if (isAnomaly) {
                Anomaly anomaly = new Anomaly(
                    input.getRawData().getSourceId(),
                    value,
                    System.currentTimeMillis(),
                    "Value exceeds normal range"
                );
                detectedAnomalies.add(anomaly);
                
                input.setHasAnomaly(true);
                input.addAnomaly(anomaly);
                
                input.addProcessorResult(getName(), 
                    String.format("ANOMALY DETECTED: value=%.2f, mean=%.2f, std=%.2f",
                        value, mean, Math.sqrt(variance)));
                
                logger.warn("检测到异常: source=" + input.getRawData().getSourceId() + 
                    ", value=" + String.format("%.2f", value));
            } else {
                updateStats(value);
                
                input.addProcessorResult(getName(), 
                    String.format("Normal: value=%.2f, mean=%.2f", value, mean));
            }
            
            return input;
            
        } catch (Exception e) {
            throw new ProcessingException("异常检测失败: " + e.getMessage(), e);
        }
    }
    
    private double calculateValue(byte[] data) {
        long sum = 0;
        for (byte b : data) {
            sum += (b & 0xFF);
        }
        return (double) sum / data.length;
    }
    
    private boolean detectAnomaly(double value) {
        if (sampleCount < 10) {
            return false;
        }
        
        double stdDev = Math.sqrt(variance);
        double lowerBound = mean - thresholdMultiplier * stdDev;
        double upperBound = mean + thresholdMultiplier * stdDev;
        
        return value < lowerBound || value > upperBound;
    }
    
    private void updateStats(double value) {
        sampleCount++;
        
        double delta = value - mean;
        mean += delta / sampleCount;
        
        double delta2 = value - mean;
        variance = variance + (delta * delta2 - variance) / sampleCount;
    }
    
    public List<Anomaly> getDetectedAnomalies() {
        return new ArrayList<>(detectedAnomalies);
    }
    
    public void clearAnomalies() {
        detectedAnomalies.clear();
    }
    
    public double getThresholdMultiplier() {
        return thresholdMultiplier;
    }
    
    public void setThresholdMultiplier(double thresholdMultiplier) {
        this.thresholdMultiplier = thresholdMultiplier;
    }
}

class FrameExtractor implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(FrameExtractor.class);
    
    private int frameInterval = 30;
    private int maxFrames = 100;
    private int extractedFrames = 0;
    
    @Override
    public String getName() {
        return "FrameExtractor";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        try {
            byte[] videoData = input.getProcessedData();
            if (videoData == null || videoData.length == 0) {
                input.addProcessorResult(getName(), "No video data");
                return input;
            }
            
            List<byte[]> frames = extractFrames(videoData);
            extractedFrames += frames.size();
            
            input.setExtractedFrames(frames);
            
            input.addProcessorResult(getName(), 
                String.format("Extracted %d frames, total: %d", 
                    frames.size(), extractedFrames));
            
            logger.debug("帧提取完成: frames=" + frames.size());
            
            return input;
            
        } catch (Exception e) {
            throw new ProcessingException("帧提取失败: " + e.getMessage(), e);
        }
    }
    
    private List<byte[]> extractFrames(byte[] videoData) {
        List<byte[]> frames = new ArrayList<>();
        
        int frameSize = 1024 * 1024;
        int totalFrames = Math.min(maxFrames, videoData.length / frameSize);
        
        for (int i = 0; i < totalFrames; i += frameInterval) {
            int start = i * frameSize;
            if (start + frameSize > videoData.length) {
                break;
            }
            
            byte[] frame = new byte[frameSize];
            System.arraycopy(videoData, start, frame, 0, frameSize);
            frames.add(frame);
        }
        
        return frames;
    }
    
    public int getFrameInterval() {
        return frameInterval;
    }
    
    public void setFrameInterval(int frameInterval) {
        this.frameInterval = frameInterval;
    }
    
    public int getMaxFrames() {
        return maxFrames;
    }
    
    public void setMaxFrames(int maxFrames) {
        this.maxFrames = maxFrames;
    }
    
    public int getExtractedFrames() {
        return extractedFrames;
    }
}

class MetadataExtractor implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(MetadataExtractor.class);
    
    private final Map<String, String> metadata = new ConcurrentHashMap<>();
    
    @Override
    public String getName() {
        return "MetadataExtractor";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        try {
            RawData rawData = input.getRawData();
            if (rawData == null) {
                input.addProcessorResult(getName(), "No raw data");
                return input;
            }
            
            Map<String, Object> extractedMetadata = new HashMap<>();
            
            extractedMetadata.put("sourceId", rawData.getSourceId());
            extractedMetadata.put("sourceType", rawData.getSourceType());
            extractedMetadata.put("timestamp", rawData.getTimestamp());
            extractedMetadata.put("dataSize", rawData.getData().length);
            
            String fileName = rawData.getFileName();
            if (fileName != null) {
                extractedMetadata.put("fileName", fileName);
                String extension = getFileExtension(fileName);
                extractedMetadata.put("fileExtension", extension);
                extractedMetadata.put("fileType", detectFileType(extension));
            }
            
            Map<String, String> tags = rawData.getTags();
            if (tags != null) {
                extractedMetadata.putAll(tags);
            }
            
            if (rawData.getData() != null) {
                byte[] data = rawData.getData();
                extractedMetadata.put("dataHash", calculateHash(data));
                extractedMetadata.put("entropy", calculateEntropy(data));
            }
            
            input.setMetadata(extractedMetadata);
            
            input.addProcessorResult(getName(), 
                String.format("Extracted %d metadata fields", extractedMetadata.size()));
            
            logger.trace("元数据提取完成: fields=" + extractedMetadata.size());
            
            return input;
            
        } catch (Exception e) {
            throw new ProcessingException("元数据提取失败: " + e.getMessage(), e);
        }
    }
    
    private String getFileExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        if (dotIndex > 0 && dotIndex < fileName.length() - 1) {
            return fileName.substring(dotIndex + 1).toLowerCase();
        }
        return "";
    }
    
    private String detectFileType(String extension) {
        Map<String, String> typeMap = new HashMap<>();
        typeMap.put("dwg", "CAD Drawing");
        typeMap.put("dxf", "CAD Drawing");
        typeMap.put("stp", "3D Model");
        typeMap.put("step", "3D Model");
        typeMap.put("obj", "3D Model");
        typeMap.put("stl", "3D Model");
        typeMap.put("mp4", "Video");
        typeMap.put("avi", "Video");
        typeMap.put("mkv", "Video");
        typeMap.put("jpg", "Image");
        typeMap.put("jpeg", "Image");
        typeMap.put("png", "Image");
        typeMap.put("log", "Log File");
        typeMap.put("csv", "CSV Data");
        typeMap.put("json", "JSON Data");
        typeMap.put("xml", "XML Data");
        
        return typeMap.getOrDefault(extension, "Unknown");
    }
    
    private int calculateHash(byte[] data) {
        int hash = 0;
        for (byte b : data) {
            hash = 31 * hash + (b & 0xFF);
        }
        return hash;
    }
    
    private double calculateEntropy(byte[] data) {
        if (data == null || data.length == 0) {
            return 0.0;
        }
        
        int[] counts = new int[256];
        for (byte b : data) {
            counts[b & 0xFF]++;
        }
        
        double entropy = 0.0;
        for (int count : counts) {
            if (count > 0) {
                double p = (double) count / data.length;
                entropy -= p * (Math.log(p) / Math.log(2));
            }
        }
        
        return entropy;
    }
}

class VersionTracker implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(VersionTracker.class);
    
    private final Map<String, Integer> fileVersions = new ConcurrentHashMap<>();
    private final Map<String, List<VersionEntry>> versionHistory = new ConcurrentHashMap<>();
    
    @Override
    public String getName() {
        return "VersionTracker";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        try {
            RawData rawData = input.getRawData();
            if (rawData == null || rawData.getFileName() == null) {
                input.addProcessorResult(getName(), "No file to track");
                return input;
            }
            
            String fileName = rawData.getFileName();
            int newVersion = fileVersions.getOrDefault(fileName, 0) + 1;
            
            fileVersions.put(fileName, newVersion);
            
            VersionEntry entry = new VersionEntry(
                fileName,
                newVersion,
                System.currentTimeMillis(),
                rawData.getData() != null ? rawData.getData().length : 0,
                rawData.getSourceId()
            );
            
            versionHistory.computeIfAbsent(fileName, k -> new ArrayList<>()).add(entry);
            
            input.setVersion(newVersion);
            input.setVersionEntry(entry);
            
            input.addProcessorResult(getName(), 
                String.format("Tracked version: v%d for %s", newVersion, fileName));
            
            logger.debug("版本追踪完成: file=" + fileName + ", version=" + newVersion);
            
            return input;
            
        } catch (Exception e) {
            throw new ProcessingException("版本追踪失败: " + e.getMessage(), e);
        }
    }
    
    public int getCurrentVersion(String fileName) {
        return fileVersions.getOrDefault(fileName, 0);
    }
    
    public List<VersionEntry> getVersionHistory(String fileName) {
        return versionHistory.getOrDefault(fileName, new ArrayList<>());
    }
    
    public void clearVersionHistory(String fileName) {
        versionHistory.remove(fileName);
        fileVersions.remove(fileName);
    }
}

class LogParser implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(LogParser.class);
    
    private final List<String> errorPatterns = Arrays.asList(
        "ERROR", "error", "Exception", "exception",
        "FAIL", "fail", "FAILED", "failed"
    );
    
    private final List<String> warningPatterns = Arrays.asList(
        "WARN", "warn", "WARNING", "warning"
    );
    
    @Override
    public String getName() {
        return "LogParser";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        try {
            byte[] data = input.getProcessedData();
            if (data == null || data.length == 0) {
                input.addProcessorResult(getName(), "No log data");
                return input;
            }
            
            String logContent = new String(data);
            String[] lines = logContent.split("\n");
            
            LogAnalysisResult result = new LogAnalysisResult();
            result.setTotalLines(lines.length);
            
            for (String line : lines) {
                String lowerLine = line.toLowerCase();
                
                for (String pattern : errorPatterns) {
                    if (lowerLine.contains(pattern.toLowerCase())) {
                        result.incrementErrors();
                        result.addErrorLine(line);
                        break;
                    }
                }
                
                for (String pattern : warningPatterns) {
                    if (lowerLine.contains(pattern.toLowerCase())) {
                        result.incrementWarnings();
                        break;
                    }
                }
            }
            
            input.setLogAnalysisResult(result);
            
            input.addProcessorResult(getName(), 
                String.format("Parsed %d lines, errors=%d, warnings=%d",
                    result.getTotalLines(), result.getErrors(), result.getWarnings()));
            
            if (result.getErrors() > 0) {
                input.setHasAnomaly(true);
                logger.warn("日志分析发现错误: errors=" + result.getErrors());
            }
            
            return input;
            
        } catch (Exception e) {
            throw new ProcessingException("日志解析失败: " + e.getMessage(), e);
        }
    }
}

class LogAggregator implements DataProcessor {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LogManager.getLogger(LogAggregator.class);
    
    private int maxLogsPerBatch = 1000;
    private long maxBatchIntervalMs = 60000;
    private final List<String> logBuffer = new ArrayList<>();
    private long firstLogTime = 0;
    
    @Override
    public String getName() {
        return "LogAggregator";
    }
    
    @Override
    public ProcessedData process(ProcessedData input) throws ProcessingException {
        try {
            byte[] data = input.getProcessedData();
            if (data == null || data.length == 0) {
                input.addProcessorResult(getName(), "No log data");
                return input;
            }
            
            String logLine = new String(data);
            
            synchronized (logBuffer) {
                logBuffer.add(logLine);
                
                if (firstLogTime == 0) {
                    firstLogTime = System.currentTimeMillis();
                }
                
                if (logBuffer.size() >= maxLogsPerBatch ||
                    (System.currentTimeMillis() - firstLogTime) >= maxBatchIntervalMs) {
                    
                    StringBuilder aggregated = new StringBuilder();
                    for (String line : logBuffer) {
                        aggregated.append(line).append("\n");
                    }
                    
                    input.setProcessedData(aggregated.toString().getBytes());
                    input.setProcessedSize(aggregated.length());
                    
                    input.addProcessorResult(getName(),
                        String.format("Aggregated %d log entries", logBuffer.size()));
                    
                    logger.debug("日志聚合完成: entries=" + logBuffer.size());
                    
                    logBuffer.clear();
                    firstLogTime = 0;
                } else {
                    input.addProcessorResult(getName(), 
                        String.format("Queued: %d/%d logs", logBuffer.size(), maxLogsPerBatch));
                }
            }
            
            return input;
            
        } catch (Exception e) {
            throw new ProcessingException("日志聚合失败: " + e.getMessage(), e);
        }
    }
    
    public int getMaxLogsPerBatch() {
        return maxLogsPerBatch;
    }
    
    public void setMaxLogsPerBatch(int maxLogsPerBatch) {
        this.maxLogsPerBatch = maxLogsPerBatch;
    }
    
    public long getMaxBatchIntervalMs() {
        return maxBatchIntervalMs;
    }
    
    public void setMaxBatchIntervalMs(long maxBatchIntervalMs) {
        this.maxBatchIntervalMs = maxBatchIntervalMs;
    }
}

class RawData implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private final String sourceId;
    private final String sourceType;
    private final byte[] data;
    private final long timestamp;
    private String fileName;
    private final Map<String, String> tags = new ConcurrentHashMap<>();
    
    public RawData(String sourceId, String sourceType, byte[] data) {
        this.sourceId = sourceId;
        this.sourceType = sourceType;
        this.data = data != null ? data.clone() : new byte[0];
        this.timestamp = System.currentTimeMillis();
    }

    public String getSourceId() {
        return sourceId;
    }

    public String getSourceType() {
        return sourceType;
    }

    public byte[] getData() {
        return data.clone();
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public Map<String, String> getTags() {
        return tags;
    }

    public void addTag(String key, String value) {
        tags.put(key, value);
    }
}

class ProcessedData implements Serializable {
    private static final long serialVersionUID = 1L;
    
    public enum Status {
        PENDING,
        PROCESSING,
        COMPLETED,
        FAILED
    }
    
    private RawData rawData;
    private String pipelineId;
    private byte[] processedData;
    private int processedSize;
    private Status status = Status.PENDING;
    private String errorMessage;
    
    private long startTime;
    private long endTime;
    
    private boolean compressed = false;
    private double compressionRatio = 0.0;
    
    private Map<String, Object> metadata = new ConcurrentHashMap<>();
    private List<String> processorResults = new ArrayList<>();
    
    private List<byte[]> extractedFrames;
    
    private boolean hasAnomaly = false;
    private List<Anomaly> anomalies = new ArrayList<>();
    
    private int version = 0;
    private VersionEntry versionEntry;
    
    private LogAnalysisResult logAnalysisResult;
    
    private boolean syncPending = false;
    private int syncIntervalMinutes = 5;
    private long syncedTime = 0;
    
    public ProcessedData() {
    }

    public RawData getRawData() {
        return rawData;
    }

    public void setRawData(RawData rawData) {
        this.rawData = rawData;
    }

    public String getPipelineId() {
        return pipelineId;
    }

    public void setPipelineId(String pipelineId) {
        this.pipelineId = pipelineId;
    }

    public byte[] getProcessedData() {
        return processedData != null ? processedData.clone() : null;
    }

    public void setProcessedData(byte[] processedData) {
        this.processedData = processedData != null ? processedData.clone() : null;
    }

    public int getProcessedSize() {
        return processedSize;
    }

    public void setProcessedSize(int processedSize) {
        this.processedSize = processedSize;
    }

    public Status getStatus() {
        return status;
    }

    public void setStatus(Status status) {
        this.status = status;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public long getStartTime() {
        return startTime;
    }

    public void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    public long getEndTime() {
        return endTime;
    }

    public void setEndTime(long endTime) {
        this.endTime = endTime;
    }

    public boolean isCompressed() {
        return compressed;
    }

    public void setCompressed(boolean compressed) {
        this.compressed = compressed;
    }

    public double getCompressionRatio() {
        return compressionRatio;
    }

    public void setCompressionRatio(double compressionRatio) {
        this.compressionRatio = compressionRatio;
    }

    public Map<String, Object> getMetadata() {
        return metadata;
    }

    public void setMetadata(Map<String, Object> metadata) {
        this.metadata = metadata;
    }

    public List<String> getProcessorResults() {
        return processorResults;
    }

    public void addProcessorResult(String processorName, String result) {
        this.processorResults.add(processorName + ": " + result);
    }

    public List<byte[]> getExtractedFrames() {
        return extractedFrames;
    }

    public void setExtractedFrames(List<byte[]> extractedFrames) {
        this.extractedFrames = extractedFrames;
    }

    public boolean isHasAnomaly() {
        return hasAnomaly;
    }

    public void setHasAnomaly(boolean hasAnomaly) {
        this.hasAnomaly = hasAnomaly;
    }

    public List<Anomaly> getAnomalies() {
        return anomalies;
    }

    public void addAnomaly(Anomaly anomaly) {
        this.anomalies.add(anomaly);
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }

    public VersionEntry getVersionEntry() {
        return versionEntry;
    }

    public void setVersionEntry(VersionEntry versionEntry) {
        this.versionEntry = versionEntry;
    }

    public LogAnalysisResult getLogAnalysisResult() {
        return logAnalysisResult;
    }

    public void setLogAnalysisResult(LogAnalysisResult logAnalysisResult) {
        this.logAnalysisResult = logAnalysisResult;
    }

    public boolean isSyncPending() {
        return syncPending;
    }

    public void setSyncPending(boolean syncPending) {
        this.syncPending = syncPending;
    }

    public int getSyncIntervalMinutes() {
        return syncIntervalMinutes;
    }

    public void setSyncIntervalMinutes(int syncIntervalMinutes) {
        this.syncIntervalMinutes = syncIntervalMinutes;
    }

    public long getSyncedTime() {
        return syncedTime;
    }

    public void setSyncedTime(long syncedTime) {
        this.syncedTime = syncedTime;
    }
}

class CachedData implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private final String key;
    private final ProcessedData data;
    private final long cacheTime;
    private int accessCount = 0;
    
    public CachedData(String key, ProcessedData data) {
        this.key = key;
        this.data = data;
        this.cacheTime = System.currentTimeMillis();
    }

    public String getKey() {
        return key;
    }

    public ProcessedData getData() {
        return data;
    }

    public long getCacheTime() {
        return cacheTime;
    }

    public int getAccessCount() {
        return accessCount;
    }

    public void incrementAccessCount() {
        this.accessCount++;
    }
}

class Anomaly implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private final String sourceId;
    private final double value;
    private final long timestamp;
    private final String message;
    
    public Anomaly(String sourceId, double value, long timestamp, String message) {
        this.sourceId = sourceId;
        this.value = value;
        this.timestamp = timestamp;
        this.message = message;
    }

    public String getSourceId() {
        return sourceId;
    }

    public double getValue() {
        return value;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getMessage() {
        return message;
    }
}

class VersionEntry implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private final String fileName;
    private final int version;
    private final long timestamp;
    private final long size;
    private final String sourceId;
    
    public VersionEntry(String fileName, int version, long timestamp, long size, String sourceId) {
        this.fileName = fileName;
        this.version = version;
        this.timestamp = timestamp;
        this.size = size;
        this.sourceId = sourceId;
    }

    public String getFileName() {
        return fileName;
    }

    public int getVersion() {
        return version;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public long getSize() {
        return size;
    }

    public String getSourceId() {
        return sourceId;
    }
}

class LogAnalysisResult implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private int totalLines = 0;
    private int errors = 0;
    private int warnings = 0;
    private final List<String> errorLines = new ArrayList<>();
    
    public int getTotalLines() {
        return totalLines;
    }
    
    public void setTotalLines(int totalLines) {
        this.totalLines = totalLines;
    }
    
    public int getErrors() {
        return errors;
    }
    
    public void incrementErrors() {
        this.errors++;
    }
    
    public int getWarnings() {
        return warnings;
    }
    
    public void incrementWarnings() {
        this.warnings++;
    }
    
    public List<String> getErrorLines() {
        return errorLines;
    }
    
    public void addErrorLine(String line) {
        this.errorLines.add(line);
    }
}
