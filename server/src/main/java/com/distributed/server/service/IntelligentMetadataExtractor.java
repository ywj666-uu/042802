package com.distributed.server.service;

import com.distributed.common.model.FileMetadata;
import com.distributed.common.model.FileSummary;
import com.distributed.common.wasm.WasmModuleManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class IntelligentMetadataExtractor {
    private static final Logger logger = LogManager.getLogger(IntelligentMetadataExtractor.class);
    
    private static volatile IntelligentMetadataExtractor instance;
    
    private final WasmModuleManager wasmManager;
    private final Map<String, MetadataExtractor> extractors = new ConcurrentHashMap<>();
    private final Map<String, ClassificationModel> classificationModels = new ConcurrentHashMap<>();
    
    private final AtomicLong totalExtractions = new AtomicLong(0);
    private final AtomicLong totalClassifications = new AtomicLong(0);
    
    private boolean useWasmModules = true;
    private boolean useRuleBased = true;

    private IntelligentMetadataExtractor(WasmModuleManager wasmManager) {
        this.wasmManager = wasmManager;
        initializeExtractors();
        initializeClassificationModels();
    }

    public static synchronized IntelligentMetadataExtractor getInstance(WasmModuleManager wasmManager) {
        if (instance == null) {
            instance = new IntelligentMetadataExtractor(wasmManager);
        }
        return instance;
    }

    public static IntelligentMetadataExtractor getInstance() {
        if (instance == null) {
            instance = new IntelligentMetadataExtractor(WasmModuleManager.getInstance());
        }
        return instance;
    }

    private void initializeExtractors() {
        registerExtractor(ExtractorType.TEXT, new TextMetadataExtractor());
        registerExtractor(ExtractorType.IMAGE, new ImageMetadataExtractor());
        registerExtractor(ExtractorType.VIDEO, new VideoMetadataExtractor());
        registerExtractor(ExtractorType.CAD, new CADMetadataExtractor());
        registerExtractor(ExtractorType.DOCUMENT, new DocumentMetadataExtractor());
        registerExtractor(ExtractorType.AUDIO, new AudioMetadataExtractor());
        registerExtractor(ExtractorType.LOG, new LogMetadataExtractor());
        registerExtractor(ExtractorType.GENERIC, new GenericMetadataExtractor());
        
        logger.info("元数据提取器已初始化: " + extractors.size() + " 个");
    }

    private void initializeClassificationModels() {
        registerClassificationModel("auto-industry", new AutoIndustryClassifier());
        registerClassificationModel("tourism", new TourismClassifier());
        registerClassificationModel("iot-sensor", new IotSensorClassifier());
        registerClassificationModel("generic", new GenericClassifier());
        
        logger.info("分类模型已初始化: " + classificationModels.size() + " 个");
    }

    public void registerExtractor(ExtractorType type, MetadataExtractor extractor) {
        extractors.put(type.name(), extractor);
    }

    public void registerClassificationModel(String name, ClassificationModel model) {
        classificationModels.put(name, model);
    }

    public ExtractedMetadata extract(File file) throws ExtractionException {
        return extract(file, detectFileType(file));
    }

    public ExtractedMetadata extract(File file, FileType fileType) throws ExtractionException {
        if (file == null || !file.exists()) {
            throw new ExtractionException("文件不存在");
        }
        
        ExtractorType extractorType = mapFileTypeToExtractor(fileType);
        MetadataExtractor extractor = extractors.get(extractorType.name());
        
        if (extractor == null) {
            extractor = extractors.get(ExtractorType.GENERIC.name());
        }
        
        try {
            ExtractedMetadata metadata = extractor.extract(file, fileType);
            totalExtractions.incrementAndGet();
            
            metadata.setSourceFile(file.getAbsolutePath());
            metadata.setExtractionTime(System.currentTimeMillis());
            metadata.setExtractorType(extractorType);
            metadata.setFileType(fileType);
            
            if (useWasmModules && wasmManager != null && wasmManager.isEnabled()) {
                try {
                    enhanceWithWasm(metadata, file);
                } catch (Exception e) {
                    logger.debug("WASM增强失败，使用规则基结果: " + e.getMessage());
                }
            }
            
            logger.debug("元数据提取完成: file=" + file.getName() + 
                ", fields=" + metadata.getFieldCount());
            
            return metadata;
            
        } catch (Exception e) {
            throw new ExtractionException("元数据提取失败: " + e.getMessage(), e);
        }
    }

    public ClassificationResult classify(File file) throws ClassificationException {
        return classify(file, "generic");
    }

    public ClassificationResult classify(File file, String modelName) throws ClassificationException {
        if (file == null || !file.exists()) {
            throw new ClassificationException("文件不存在");
        }
        
        ClassificationModel model = classificationModels.get(modelName);
        if (model == null) {
            model = classificationModels.get("generic");
        }
        
        try {
            FileType fileType = detectFileType(file);
            ClassificationResult result = model.classify(file, fileType);
            totalClassifications.incrementAndGet();
            
            result.setSourceFile(file.getAbsolutePath());
            result.setClassificationTime(System.currentTimeMillis());
            result.setModelName(modelName);
            result.setFileType(fileType);
            
            logger.debug("分类完成: file=" + file.getName() + 
                ", category=" + result.getPrimaryCategory());
            
            return result;
            
        } catch (Exception e) {
            throw new ClassificationException("分类失败: " + e.getMessage(), e);
        }
    }

    private void enhanceWithWasm(ExtractedMetadata metadata, File file) {
        if (!wasmManager.hasModule("metadata-enhancer")) {
            return;
        }
        
        String instanceId = null;
        try {
            instanceId = wasmManager.createInstanceReturnId("metadata-enhancer");
            
            String fileName = file.getName();
            byte[] fileNameBytes = fileName.getBytes();
            
            long result = (Long) wasmManager.executeFunction(
                instanceId, 
                "enhance_metadata", 
                fileNameBytes, 
                file.length()
            );
            
            if (result > 0) {
                metadata.addTag("wasm-enhanced");
            }
            
        } catch (Exception e) {
            logger.debug("WASM增强执行失败: " + e.getMessage());
        } finally {
            if (instanceId != null) {
                wasmManager.destroyInstance(instanceId);
            }
        }
    }

    private FileType detectFileType(File file) {
        String fileName = file.getName().toLowerCase();
        
        if (isCADFile(fileName)) {
            return FileType.CAD;
        } else if (is3DModelFile(fileName)) {
            return FileType.MODEL_3D;
        } else if (isImageFile(fileName)) {
            return FileType.IMAGE;
        } else if (isVideoFile(fileName)) {
            return FileType.VIDEO;
        } else if (isAudioFile(fileName)) {
            return FileType.AUDIO;
        } else if (isDocumentFile(fileName)) {
            return FileType.DOCUMENT;
        } else if (isTextFile(fileName)) {
            return FileType.TEXT;
        } else if (isLogFile(fileName)) {
            return FileType.LOG;
        } else if (isDataFile(fileName)) {
            return FileType.DATA;
        } else {
            return FileType.OTHER;
        }
    }

    private ExtractorType mapFileTypeToExtractor(FileType fileType) {
        switch (fileType) {
            case CAD:
            case MODEL_3D:
                return ExtractorType.CAD;
            case IMAGE:
                return ExtractorType.IMAGE;
            case VIDEO:
                return ExtractorType.VIDEO;
            case AUDIO:
                return ExtractorType.AUDIO;
            case DOCUMENT:
                return ExtractorType.DOCUMENT;
            case TEXT:
                return ExtractorType.TEXT;
            case LOG:
                return ExtractorType.LOG;
            default:
                return ExtractorType.GENERIC;
        }
    }

    private boolean isCADFile(String fileName) {
        return fileName.endsWith(".dwg") ||
               fileName.endsWith(".dxf") ||
               fileName.endsWith(".dwf") ||
               fileName.endsWith(".dwt");
    }

    private boolean is3DModelFile(String fileName) {
        return fileName.endsWith(".obj") ||
               fileName.endsWith(".stl") ||
               fileName.endsWith(".step") ||
               fileName.endsWith(".stp") ||
               fileName.endsWith(".igs") ||
               fileName.endsWith(".iges") ||
               fileName.endsWith(".fbx") ||
               fileName.endsWith(".blend") ||
               fileName.endsWith(".3ds") ||
               fileName.endsWith(".ma") ||
               fileName.endsWith(".mb");
    }

    private boolean isImageFile(String fileName) {
        return fileName.endsWith(".jpg") ||
               fileName.endsWith(".jpeg") ||
               fileName.endsWith(".png") ||
               fileName.endsWith(".gif") ||
               fileName.endsWith(".bmp") ||
               fileName.endsWith(".webp") ||
               fileName.endsWith(".tiff") ||
               fileName.endsWith(".tif") ||
               fileName.endsWith(".svg") ||
               fileName.endsWith(".ico");
    }

    private boolean isVideoFile(String fileName) {
        return fileName.endsWith(".mp4") ||
               fileName.endsWith(".avi") ||
               fileName.endsWith(".mkv") ||
               fileName.endsWith(".mov") ||
               fileName.endsWith(".wmv") ||
               fileName.endsWith(".flv") ||
               fileName.endsWith(".webm") ||
               fileName.endsWith(".m4v") ||
               fileName.endsWith(".3gp");
    }

    private boolean isAudioFile(String fileName) {
        return fileName.endsWith(".mp3") ||
               fileName.endsWith(".wav") ||
               fileName.endsWith(".flac") ||
               fileName.endsWith(".aac") ||
               fileName.endsWith(".ogg") ||
               fileName.endsWith(".wma") ||
               fileName.endsWith(".m4a") ||
               fileName.endsWith(".ape");
    }

    private boolean isDocumentFile(String fileName) {
        return fileName.endsWith(".pdf") ||
               fileName.endsWith(".doc") ||
               fileName.endsWith(".docx") ||
               fileName.endsWith(".xls") ||
               fileName.endsWith(".xlsx") ||
               fileName.endsWith(".ppt") ||
               fileName.endsWith(".pptx") ||
               fileName.endsWith(".odt") ||
               fileName.endsWith(".ods") ||
               fileName.endsWith(".odp");
    }

    private boolean isTextFile(String fileName) {
        return fileName.endsWith(".txt") ||
               fileName.endsWith(".md") ||
               fileName.endsWith(".json") ||
               fileName.endsWith(".xml") ||
               fileName.endsWith(".yaml") ||
               fileName.endsWith(".yml") ||
               fileName.endsWith(".ini") ||
               fileName.endsWith(".cfg") ||
               fileName.endsWith(".conf") ||
               fileName.endsWith(".properties") ||
               fileName.endsWith(".html") ||
               fileName.endsWith(".htm") ||
               fileName.endsWith(".css") ||
               fileName.endsWith(".js");
    }

    private boolean isLogFile(String fileName) {
        return fileName.endsWith(".log") ||
               fileName.contains(".log.") ||
               fileName.startsWith("log_") ||
               fileName.endsWith(".trace");
    }

    private boolean isDataFile(String fileName) {
        return fileName.endsWith(".csv") ||
               fileName.endsWith(".parquet") ||
               fileName.endsWith(".orc") ||
               fileName.endsWith(".avro") ||
               fileName.endsWith(".h5") ||
               fileName.endsWith(".hdf5") ||
               fileName.endsWith(".mat");
    }

    public long getTotalExtractions() {
        return totalExtractions.get();
    }

    public long getTotalClassifications() {
        return totalClassifications.get();
    }

    public boolean isUseWasmModules() {
        return useWasmModules;
    }

    public void setUseWasmModules(boolean useWasmModules) {
        this.useWasmModules = useWasmModules;
    }

    public boolean isUseRuleBased() {
        return useRuleBased;
    }

    public void setUseRuleBased(boolean useRuleBased) {
        this.useRuleBased = useRuleBased;
    }

    public void shutdown() {
        extractors.clear();
        classificationModels.clear();
        instance = null;
        logger.info("智能元数据提取器已关闭");
    }
}

interface MetadataExtractor {
    ExtractedMetadata extract(File file, FileType fileType) throws Exception;
}

interface ClassificationModel {
    ClassificationResult classify(File file, FileType fileType) throws Exception;
}

enum ExtractorType {
    TEXT,
    IMAGE,
    VIDEO,
    CAD,
    DOCUMENT,
    AUDIO,
    LOG,
    GENERIC
}

enum FileType {
    CAD("CAD图纸"),
    MODEL_3D("3D模型"),
    IMAGE("图片"),
    VIDEO("视频"),
    AUDIO("音频"),
    DOCUMENT("文档"),
    TEXT("文本"),
    LOG("日志"),
    DATA("数据文件"),
    OTHER("其他");
    
    private final String description;
    
    FileType(String description) {
        this.description = description;
    }
    
    public String getDescription() {
        return description;
    }
}

class ExtractedMetadata implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String sourceFile;
    private FileType fileType;
    private ExtractorType extractorType;
    private long extractionTime;
    
    private final Map<String, Object> fields = new ConcurrentHashMap<>();
    private final Set<String> tags = ConcurrentHashMap.newKeySet();
    private final List<String> keywords = new ArrayList<>();
    
    private String fileSize;
    private String lastModified;
    private String fileExtension;
    private String fileName;
    
    public ExtractedMetadata() {
    }

    public void addField(String key, Object value) {
        fields.put(key, value);
    }

    public Object getField(String key) {
        return fields.get(key);
    }

    public void addTag(String tag) {
        tags.add(tag);
    }

    public void addKeyword(String keyword) {
        keywords.add(keyword);
    }

    public int getFieldCount() {
        return fields.size();
    }

    public String getSourceFile() {
        return sourceFile;
    }

    public void setSourceFile(String sourceFile) {
        this.sourceFile = sourceFile;
    }

    public FileType getFileType() {
        return fileType;
    }

    public void setFileType(FileType fileType) {
        this.fileType = fileType;
    }

    public ExtractorType getExtractorType() {
        return extractorType;
    }

    public void setExtractorType(ExtractorType extractorType) {
        this.extractorType = extractorType;
    }

    public long getExtractionTime() {
        return extractionTime;
    }

    public void setExtractionTime(long extractionTime) {
        this.extractionTime = extractionTime;
    }

    public Map<String, Object> getFields() {
        return fields;
    }

    public Set<String> getTags() {
        return tags;
    }

    public List<String> getKeywords() {
        return keywords;
    }

    public String getFileSize() {
        return fileSize;
    }

    public void setFileSize(String fileSize) {
        this.fileSize = fileSize;
    }

    public String getLastModified() {
        return lastModified;
    }

    public void setLastModified(String lastModified) {
        this.lastModified = lastModified;
    }

    public String getFileExtension() {
        return fileExtension;
    }

    public void setFileExtension(String fileExtension) {
        this.fileExtension = fileExtension;
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }
}

class ClassificationResult implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String sourceFile;
    private FileType fileType;
    private String modelName;
    private long classificationTime;
    
    private String primaryCategory;
    private double primaryConfidence;
    private final Map<String, Double> secondaryCategories = new LinkedHashMap<>();
    
    private final List<String> detectedFeatures = new ArrayList<>();
    private final Map<String, Object> additionalInfo = new ConcurrentHashMap<>();
    
    private IndustryType industry;
    private DataImportance importance;
    private StorageTier recommendedTier;

    public ClassificationResult() {
    }

    public String getSourceFile() {
        return sourceFile;
    }

    public void setSourceFile(String sourceFile) {
        this.sourceFile = sourceFile;
    }

    public FileType getFileType() {
        return fileType;
    }

    public void setFileType(FileType fileType) {
        this.fileType = fileType;
    }

    public String getModelName() {
        return modelName;
    }

    public void setModelName(String modelName) {
        this.modelName = modelName;
    }

    public long getClassificationTime() {
        return classificationTime;
    }

    public void setClassificationTime(long classificationTime) {
        this.classificationTime = classificationTime;
    }

    public String getPrimaryCategory() {
        return primaryCategory;
    }

    public void setPrimaryCategory(String primaryCategory) {
        this.primaryCategory = primaryCategory;
    }

    public double getPrimaryConfidence() {
        return primaryConfidence;
    }

    public void setPrimaryConfidence(double primaryConfidence) {
        this.primaryConfidence = primaryConfidence;
    }

    public Map<String, Double> getSecondaryCategories() {
        return secondaryCategories;
    }

    public void addSecondaryCategory(String category, double confidence) {
        secondaryCategories.put(category, confidence);
    }

    public List<String> getDetectedFeatures() {
        return detectedFeatures;
    }

    public void addDetectedFeature(String feature) {
        detectedFeatures.add(feature);
    }

    public Map<String, Object> getAdditionalInfo() {
        return additionalInfo;
    }

    public void addAdditionalInfo(String key, Object value) {
        additionalInfo.put(key, value);
    }

    public IndustryType getIndustry() {
        return industry;
    }

    public void setIndustry(IndustryType industry) {
        this.industry = industry;
    }

    public DataImportance getImportance() {
        return importance;
    }

    public void setImportance(DataImportance importance) {
        this.importance = importance;
    }

    public StorageTier getRecommendedTier() {
        return recommendedTier;
    }

    public void setRecommendedTier(StorageTier recommendedTier) {
        this.recommendedTier = recommendedTier;
    }
}

enum IndustryType {
    AUTO_INDUSTRY("汽车工业"),
    TOURISM("旅游业"),
    IOT("物联网"),
    GENERAL("通用");
    
    private final String description;
    
    IndustryType(String description) {
        this.description = description;
    }
    
    public String getDescription() {
        return description;
    }
}

enum DataImportance {
    CRITICAL("关键"),
    IMPORTANT("重要"),
    NORMAL("普通"),
    LOW("低");
    
    private final String description;
    
    DataImportance(String description) {
        this.description = description;
    }
    
    public String getDescription() {
        return description;
    }
}

enum StorageTier {
    HOT("热数据"),
    WARM("温数据"),
    COLD("冷数据"),
    ARCHIVE("归档");
    
    private final String description;
    
    StorageTier(String description) {
        this.description = description;
    }
    
    public String getDescription() {
        return description;
    }
}

class ExtractionException extends Exception {
    private static final long serialVersionUID = 1L;
    
    public ExtractionException(String message) {
        super(message);
    }
    
    public ExtractionException(String message, Throwable cause) {
        super(message, cause);
    }
}

class ClassificationException extends Exception {
    private static final long serialVersionUID = 1L;
    
    public ClassificationException(String message) {
        super(message);
    }
    
    public ClassificationException(String message, Throwable cause) {
        super(message, cause);
    }
}

class TextMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
            StringBuilder content = new StringBuilder();
            String line;
            int lineCount = 0;
            int wordCount = 0;
            
            while ((line = reader.readLine()) != null && lineCount < 1000) {
                content.append(line).append("\n");
                lineCount++;
                wordCount += line.split("\\s+").length;
            }
            
            metadata.addField("lineCount", lineCount);
            metadata.addField("wordCount", wordCount);
            
            if (content.length() > 0) {
                String text = content.toString();
                extractKeywords(metadata, text);
                detectPatterns(metadata, text);
            }
        }
        
        metadata.addTag("text");
        return metadata;
    }
    
    private void extractKeywords(ExtractedMetadata metadata, String text) {
        List<String> words = Arrays.asList(text.split("\\s+"));
        Map<String, Integer> wordFreq = new HashMap<>();
        
        for (String word : words) {
            if (word.length() >= 4) {
                wordFreq.merge(word.toLowerCase(), 1, Integer::sum);
            }
        }
        
        List<Map.Entry<String, Integer>> sorted = new ArrayList<>(wordFreq.entrySet());
        sorted.sort((a, b) -> b.getValue().compareTo(a.getValue()));
        
        int limit = Math.min(10, sorted.size());
        for (int i = 0; i < limit; i++) {
            metadata.addKeyword(sorted.get(i).getKey());
        }
    }
    
    private void detectPatterns(ExtractedMetadata metadata, String text) {
        List<Pattern> patterns = Arrays.asList(
            Pattern.compile("\\b\\d{4}[-/]\\d{2}[-/]\\d{2}\\b"),
            Pattern.compile("\\b\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\b"),
            Pattern.compile("\\berror\\b|\\bfail\\b|\\bexception\\b", Pattern.CASE_INSENSITIVE),
            Pattern.compile("\\bversion\\b|\\bv\\d+\\.\\d+\\b", Pattern.CASE_INSENSITIVE),
            Pattern.compile("\\bpart\\s*[#_-]?\\s*\\d+\\b", Pattern.CASE_INSENSITIVE)
        );
        
        List<String> patternNames = Arrays.asList(
            "containsDate",
            "containsIP",
            "containsError",
            "containsVersion",
            "containsPartNumber"
        );
        
        for (int i = 0; i < patterns.size(); i++) {
            Matcher matcher = patterns.get(i).matcher(text);
            if (matcher.find()) {
                metadata.addField(patternNames.get(i), true);
                metadata.addTag(patternNames.get(i));
            }
        }
    }
    
    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.2f KB", size / 1024.0);
        if (size < 1024 * 1024 * 1024) return String.format("%.2f MB", size / (1024.0 * 1024));
        return String.format("%.2f GB", size / (1024.0 * 1024 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class ImageMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        String extension = getExtension(file.getName()).toLowerCase();
        analyzeImageType(metadata, extension);
        
        String fileName = file.getName().toLowerCase();
        detectImageContent(metadata, fileName);
        
        metadata.addTag("image");
        return metadata;
    }
    
    private void analyzeImageType(ExtractedMetadata metadata, String extension) {
        switch (extension) {
            case "jpg":
            case "jpeg":
                metadata.addField("format", "JPEG");
                metadata.addTag("jpeg");
                break;
            case "png":
                metadata.addField("format", "PNG");
                metadata.addTag("png");
                break;
            case "gif":
                metadata.addField("format", "GIF");
                metadata.addTag("gif");
                break;
            case "webp":
                metadata.addField("format", "WebP");
                metadata.addTag("webp");
                break;
            case "svg":
                metadata.addField("format", "SVG");
                metadata.addTag("svg");
                metadata.addTag("vector");
                break;
        }
    }
    
    private void detectImageContent(ExtractedMetadata metadata, String fileName) {
        List<String> surveillancePatterns = Arrays.asList(
            "camera", "cam", "surveillance", "monitor", "cctv",
            "record", "snapshot", "live", "stream"
        );
        
        for (String pattern : surveillancePatterns) {
            if (fileName.contains(pattern)) {
                metadata.addField("isSurveillance", true);
                metadata.addTag("surveillance");
                break;
            }
        }
        
        List<String> tourismPatterns = Arrays.asList(
            "tour", "travel", "trip", "vacation", "holiday",
            "风景", "旅游", "景点", "观光", "冰雪", "ice", "snow"
        );
        
        for (String pattern : tourismPatterns) {
            if (fileName.contains(pattern.toLowerCase())) {
                metadata.addField("isTourism", true);
                metadata.addTag("tourism");
                break;
            }
        }
    }
    
    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.2f KB", size / 1024.0);
        return String.format("%.2f MB", size / (1024.0 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class VideoMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        String extension = getExtension(file.getName()).toLowerCase();
        analyzeVideoFormat(metadata, extension);
        
        String fileName = file.getName().toLowerCase();
        detectVideoContent(metadata, fileName);
        
        metadata.addField("estimatedDuration", estimateDuration(file.length(), extension));
        
        metadata.addTag("video");
        return metadata;
    }
    
    private void analyzeVideoFormat(ExtractedMetadata metadata, String extension) {
        switch (extension) {
            case "mp4":
                metadata.addField("format", "MP4");
                metadata.addTag("mp4");
                break;
            case "avi":
                metadata.addField("format", "AVI");
                metadata.addTag("avi");
                break;
            case "mkv":
                metadata.addField("format", "MKV");
                metadata.addTag("mkv");
                break;
            case "mov":
                metadata.addField("format", "QuickTime");
                metadata.addTag("quicktime");
                break;
            case "webm":
                metadata.addField("format", "WebM");
                metadata.addTag("webm");
                break;
        }
    }
    
    private void detectVideoContent(ExtractedMetadata metadata, String fileName) {
        List<String> surveillancePatterns = Arrays.asList(
            "camera", "cam", "surveillance", "monitor", "cctv",
            "record", "recording", "ch", "channel", "dvr", "nvr"
        );
        
        for (String pattern : surveillancePatterns) {
            if (fileName.contains(pattern)) {
                metadata.addField("isSurveillance", true);
                metadata.addTag("surveillance");
                metadata.addTag("security");
                break;
            }
        }
        
        List<String> tourismPatterns = Arrays.asList(
            "tour", "travel", "trip", "vacation", "holiday",
            "风景", "旅游", "景点", "观光", "冰雪", "ice", "snow",
            "滑雪", "ski", "冰雕", "ice_sculpture"
        );
        
        for (String pattern : tourismPatterns) {
            if (fileName.contains(pattern.toLowerCase())) {
                metadata.addField("isTourism", true);
                metadata.addTag("tourism");
                break;
            }
        }
        
        List<String> productionPatterns = Arrays.asList(
            "生产", "production", "line", "产线", "车间", "workshop",
            "assembly", "装配", "质检", "quality", "检验", "inspection"
        );
        
        for (String pattern : productionPatterns) {
            if (fileName.contains(pattern.toLowerCase())) {
                metadata.addField("isProduction", true);
                metadata.addTag("production");
                metadata.addTag("auto_industry");
                break;
            }
        }
    }
    
    private int estimateDuration(long fileSize, String extension) {
        double bitrateMbps = 5.0;
        switch (extension) {
            case "mp4":
                bitrateMbps = 8.0;
                break;
            case "avi":
                bitrateMbps = 15.0;
                break;
            case "mkv":
                bitrateMbps = 10.0;
                break;
            case "webm":
                bitrateMbps = 4.0;
                break;
        }
        
        double durationSeconds = (fileSize * 8.0) / (bitrateMbps * 1024 * 1024);
        return (int) durationSeconds;
    }
    
    private String formatFileSize(long size) {
        if (size < 1024 * 1024) return String.format("%.2f MB", size / (1024.0 * 1024));
        return String.format("%.2f GB", size / (1024.0 * 1024 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class CADMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        String extension = getExtension(file.getName()).toLowerCase();
        analyzeCADFormat(metadata, extension);
        
        String fileName = file.getName();
        analyzeCADContent(metadata, fileName);
        
        metadata.addTag("cad");
        metadata.addTag("auto_industry");
        return metadata;
    }
    
    private void analyzeCADFormat(ExtractedMetadata metadata, String extension) {
        switch (extension) {
            case "dwg":
                metadata.addField("format", "AutoCAD Drawing");
                metadata.addTag("autocad");
                metadata.addTag("dwg");
                break;
            case "dxf":
                metadata.addField("format", "Drawing Exchange Format");
                metadata.addTag("dxf");
                break;
            case "dwf":
                metadata.addField("format", "Design Web Format");
                metadata.addTag("dwf");
                break;
            case "stl":
                metadata.addField("format", "STL 3D Model");
                metadata.addTag("stl");
                metadata.addTag("3d_model");
                break;
            case "obj":
                metadata.addField("format", "Wavefront OBJ");
                metadata.addTag("obj");
                metadata.addTag("3d_model");
                break;
            case "step":
            case "stp":
                metadata.addField("format", "STEP 3D Model");
                metadata.addTag("step");
                metadata.addTag("3d_model");
                break;
            case "igs":
            case "iges":
                metadata.addField("format", "IGES 3D Model");
                metadata.addTag("iges");
                metadata.addTag("3d_model");
                break;
            case "fbx":
                metadata.addField("format", "FBX 3D Model");
                metadata.addTag("fbx");
                metadata.addTag("3d_model");
                break;
        }
    }
    
    private void analyzeCADContent(ExtractedMetadata metadata, String fileName) {
        List<String> partPatterns = Arrays.asList(
            "part", "零件", "component", "部件", "件号", "part_no", "part#"
        );
        
        for (String pattern : partPatterns) {
            if (fileName.toLowerCase().contains(pattern.toLowerCase())) {
                metadata.addField("isPart", true);
                metadata.addTag("part");
                break;
            }
        }
        
        List<String> assemblyPatterns = Arrays.asList(
            "assembly", "装配", "总成", "assembly_drawing", "总装"
        );
        
        for (String pattern : assemblyPatterns) {
            if (fileName.toLowerCase().contains(pattern.toLowerCase())) {
                metadata.addField("isAssembly", true);
                metadata.addTag("assembly");
                break;
            }
        }
        
        List<String> revisionPatterns = Arrays.asList(
            "rev", "revision", "版本", "版次", "v\\d+", "_r\\d+"
        );
        
        for (String pattern : revisionPatterns) {
            if (fileName.toLowerCase().matches(".*" + pattern + ".*")) {
                metadata.addField("hasRevision", true);
                metadata.addTag("revisioned");
                break;
            }
        }
        
        detectVersion(metadata, fileName);
        extractPartNumber(metadata, fileName);
    }
    
    private void detectVersion(ExtractedMetadata metadata, String fileName) {
        Pattern versionPattern = Pattern.compile("[vV](\\d+[._]\\d+)");
        Matcher matcher = versionPattern.matcher(fileName);
        if (matcher.find()) {
            metadata.addField("version", matcher.group(1));
            metadata.addTag("versioned");
        }
        
        Pattern revPattern = Pattern.compile("[rR][eE][vV][._]?(\\d+)");
        matcher = revPattern.matcher(fileName);
        if (matcher.find()) {
            metadata.addField("revision", matcher.group(1));
            metadata.addTag("revisioned");
        }
    }
    
    private void extractPartNumber(ExtractedMetadata metadata, String fileName) {
        List<Pattern> patterns = Arrays.asList(
            Pattern.compile("[Pp][Nn][#_-]?\\s*(\\w+[-_]\\w+)"),
            Pattern.compile("(\\d{5,}[-_]\\d+)"),
            Pattern.compile("[Pp][Aa][Rr][Tt][#_-]?\\s*(\\w+)")
        );
        
        for (Pattern pattern : patterns) {
            Matcher matcher = pattern.matcher(fileName);
            if (matcher.find()) {
                metadata.addField("partNumber", matcher.group(1));
                metadata.addTag("has_part_number");
                break;
            }
        }
    }
    
    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.2f KB", size / 1024.0);
        if (size < 1024 * 1024 * 1024) return String.format("%.2f MB", size / (1024.0 * 1024));
        return String.format("%.2f GB", size / (1024.0 * 1024 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class DocumentMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        String extension = getExtension(file.getName()).toLowerCase();
        analyzeDocumentFormat(metadata, extension);
        
        String fileName = file.getName();
        analyzeDocumentContent(metadata, fileName);
        
        metadata.addTag("document");
        return metadata;
    }
    
    private void analyzeDocumentFormat(ExtractedMetadata metadata, String extension) {
        switch (extension) {
            case "pdf":
                metadata.addField("format", "PDF");
                metadata.addTag("pdf");
                break;
            case "doc":
            case "docx":
                metadata.addField("format", "Microsoft Word");
                metadata.addTag("word");
                metadata.addTag("office");
                break;
            case "xls":
            case "xlsx":
                metadata.addField("format", "Microsoft Excel");
                metadata.addTag("excel");
                metadata.addTag("spreadsheet");
                metadata.addTag("office");
                break;
            case "ppt":
            case "pptx":
                metadata.addField("format", "Microsoft PowerPoint");
                metadata.addTag("powerpoint");
                metadata.addTag("presentation");
                metadata.addTag("office");
                break;
        }
    }
    
    private void analyzeDocumentContent(ExtractedMetadata metadata, String fileName) {
        List<String> technicalPatterns = Arrays.asList(
            "技术", "技术文档", "技术规范", "technical", "spec", "specification",
            "手册", "manual", "指南", "guide", "说明", "instruction"
        );
        
        for (String pattern : technicalPatterns) {
            if (fileName.toLowerCase().contains(pattern.toLowerCase())) {
                metadata.addField("isTechnical", true);
                metadata.addTag("technical");
                break;
            }
        }
        
        List<String> contractPatterns = Arrays.asList(
            "合同", "contract", "协议", "agreement", "订单", "order",
            "采购", "purchase", "销售", "sales", "商务", "business"
        );
        
        for (String pattern : contractPatterns) {
            if (fileName.toLowerCase().contains(pattern.toLowerCase())) {
                metadata.addField("isBusiness", true);
                metadata.addTag("business");
                metadata.addTag("contract");
                break;
            }
        }
        
        List<String> reportPatterns = Arrays.asList(
            "报告", "report", "分析", "analysis", "统计", "statistics",
            "调研", "research", "总结", "summary", "review"
        );
        
        for (String pattern : reportPatterns) {
            if (fileName.toLowerCase().contains(pattern.toLowerCase())) {
                metadata.addField("isReport", true);
                metadata.addTag("report");
                break;
            }
        }
    }
    
    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.2f KB", size / 1024.0);
        return String.format("%.2f MB", size / (1024.0 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class AudioMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        String extension = getExtension(file.getName()).toLowerCase();
        analyzeAudioFormat(metadata, extension);
        
        metadata.addTag("audio");
        return metadata;
    }
    
    private void analyzeAudioFormat(ExtractedMetadata metadata, String extension) {
        switch (extension) {
            case "mp3":
                metadata.addField("format", "MP3");
                metadata.addTag("mp3");
                break;
            case "wav":
                metadata.addField("format", "WAV");
                metadata.addTag("wav");
                metadata.addTag("uncompressed");
                break;
            case "flac":
                metadata.addField("format", "FLAC");
                metadata.addTag("flac");
                metadata.addTag("lossless");
                break;
            case "aac":
                metadata.addField("format", "AAC");
                metadata.addTag("aac");
                break;
            case "ogg":
                metadata.addField("format", "OGG Vorbis");
                metadata.addTag("ogg");
                break;
        }
    }
    
    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.2f KB", size / 1024.0);
        return String.format("%.2f MB", size / (1024.0 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class LogMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        analyzeLogContent(metadata, file);
        
        metadata.addTag("log");
        return metadata;
    }
    
    private void analyzeLogContent(ExtractedMetadata metadata, File file) {
        try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
            String line;
            int errorCount = 0;
            int warningCount = 0;
            int infoCount = 0;
            int totalLines = 0;
            
            while ((line = reader.readLine()) != null && totalLines < 10000) {
                totalLines++;
                String lowerLine = line.toLowerCase();
                
                if (lowerLine.contains("error") || lowerLine.contains("exception") || 
                    lowerLine.contains("fail") || lowerLine.contains("critical")) {
                    errorCount++;
                } else if (lowerLine.contains("warn") || lowerLine.contains("warning")) {
                    warningCount++;
                } else if (lowerLine.contains("info") || lowerLine.contains("information")) {
                    infoCount++;
                }
            }
            
            metadata.addField("totalLines", totalLines);
            metadata.addField("errorCount", errorCount);
            metadata.addField("warningCount", warningCount);
            metadata.addField("infoCount", infoCount);
            
            if (errorCount > 0) {
                metadata.addTag("has_errors");
                metadata.addTag("needs_attention");
            }
            
            if (warningCount > 0) {
                metadata.addTag("has_warnings");
            }
            
            if (errorCount > totalLines * 0.01) {
                metadata.addField("highErrorRate", true);
                metadata.addTag("high_error_rate");
            }
            
        } catch (Exception e) {
            metadata.addField("parseError", e.getMessage());
        }
    }
    
    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.2f KB", size / 1024.0);
        if (size < 1024 * 1024 * 1024) return String.format("%.2f MB", size / (1024.0 * 1024));
        return String.format("%.2f GB", size / (1024.0 * 1024 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class GenericMetadataExtractor implements MetadataExtractor {
    @Override
    public ExtractedMetadata extract(File file, FileType fileType) throws Exception {
        ExtractedMetadata metadata = new ExtractedMetadata();
        
        metadata.setFileName(file.getName());
        metadata.setFileSize(formatFileSize(file.length()));
        metadata.setLastModified(String.valueOf(file.lastModified()));
        metadata.setFileExtension(getExtension(file.getName()));
        
        metadata.addTag("generic");
        return metadata;
    }
    
    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.2f KB", size / 1024.0);
        if (size < 1024 * 1024 * 1024) return String.format("%.2f MB", size / (1024.0 * 1024));
        return String.format("%.2f GB", size / (1024.0 * 1024 * 1024));
    }
    
    private String getExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        return dotIndex > 0 ? fileName.substring(dotIndex + 1).toLowerCase() : "";
    }
}

class AutoIndustryClassifier implements ClassificationModel {
    @Override
    public ClassificationResult classify(File file, FileType fileType) throws Exception {
        ClassificationResult result = new ClassificationResult();
        
        String fileName = file.getName().toLowerCase();
        long fileSize = file.length();
        
        double autoScore = 0.0;
        
        if (fileType == FileType.CAD || fileType == FileType.MODEL_3D) {
            autoScore += 0.9;
        }
        
        List<String> autoKeywords = Arrays.asList(
            "auto", "汽车", "vehicle", "车辆", "part", "零件", "component", "部件",
            "assembly", "装配", "engine", "发动机", "transmission", "变速箱",
            "chassis", "底盘", "body", "车身", "paint", "涂装", "weld", "焊接",
            "production", "生产", "line", "产线", "workshop", "车间",
            "qc", "quality", "质检", "检验", "inspection", "检测",
            "dwg", "dxf", "stl", "obj", "step", "iges"
        );
        
        for (String keyword : autoKeywords) {
            if (fileName.contains(keyword)) {
                autoScore += 0.1;
                result.addDetectedFeature(keyword);
            }
        }
        
        if (fileName.matches(".*\\d{5,}.*")) {
            autoScore += 0.15;
            result.addDetectedFeature("part_number_pattern");
        }
        
        if (fileSize > 10 * 1024 * 1024) {
            autoScore += 0.05;
        }
        
        autoScore = Math.min(autoScore, 1.0);
        
        if (autoScore > 0.5) {
            result.setPrimaryCategory("Auto_Industry");
            result.setPrimaryConfidence(autoScore);
            result.setIndustry(IndustryType.AUTO_INDUSTRY);
            
            if (autoScore > 0.8) {
                result.setImportance(DataImportance.CRITICAL);
                result.setRecommendedTier(StorageTier.HOT);
            } else if (autoScore > 0.6) {
                result.setImportance(DataImportance.IMPORTANT);
                result.setRecommendedTier(StorageTier.WARM);
            } else {
                result.setImportance(DataImportance.NORMAL);
                result.setRecommendedTier(StorageTier.COLD);
            }
            
            if (fileType == FileType.CAD || fileType == FileType.MODEL_3D) {
                result.addAdditionalInfo("design_doc", true);
            }
            
            result.addSecondaryCategory("Engineering", autoScore * 0.8);
        }
        
        return result;
    }
}

class TourismClassifier implements ClassificationModel {
    @Override
    public ClassificationResult classify(File file, FileType fileType) throws Exception {
        ClassificationResult result = new ClassificationResult();
        
        String fileName = file.getName().toLowerCase();
        
        double tourismScore = 0.0;
        
        if (fileType == FileType.IMAGE || fileType == FileType.VIDEO) {
            tourismScore += 0.6;
        }
        
        List<String> tourismKeywords = Arrays.asList(
            "tour", "旅游", "travel", "旅行", "trip", "行程",
            "vacation", "假期", "holiday", "假日", "scenery", "风景",
            "sightseeing", "观光", "景点", "attraction", "冰雪", "ice", "snow",
            "ski", "滑雪", "冰雕", "ice_sculpture", "温泉", "hot_spring",
            "长白山", "changbai", "净月潭", "jingyue", "伪满", "manchukuo",
            "电影城", "film", "studio", "雕塑", "sculpture", "公园", "park"
        );
        
        for (String keyword : tourismKeywords) {
            if (fileName.contains(keyword)) {
                tourismScore += 0.1;
                result.addDetectedFeature(keyword);
            }
        }
        
        List<String> seasonPatterns = Arrays.asList(
            "winter", "冬季", "summer", "夏季", "spring", "春季", "autumn", "秋季"
        );
        
        for (String pattern : seasonPatterns) {
            if (fileName.contains(pattern)) {
                tourismScore += 0.05;
                result.addDetectedFeature("seasonal");
            }
        }
        
        tourismScore = Math.min(tourismScore, 1.0);
        
        if (tourismScore > 0.4) {
            result.setPrimaryCategory("Tourism");
            result.setPrimaryConfidence(tourismScore);
            result.setIndustry(IndustryType.TOURISM);
            
            if (fileType == FileType.VIDEO) {
                result.setImportance(DataImportance.IMPORTANT);
                result.setRecommendedTier(StorageTier.WARM);
            } else if (fileType == FileType.IMAGE) {
                result.setImportance(DataImportance.NORMAL);
                result.setRecommendedTier(StorageTier.COLD);
            } else {
                result.setImportance(DataImportance.LOW);
                result.setRecommendedTier(StorageTier.ARCHIVE);
            }
            
            result.addSecondaryCategory("Media", tourismScore * 0.7);
            result.addSecondaryCategory("Archive", tourismScore * 0.5);
        }
        
        return result;
    }
}

class IotSensorClassifier implements ClassificationModel {
    @Override
    public ClassificationResult classify(File file, FileType fileType) throws Exception {
        ClassificationResult result = new ClassificationResult();
        
        String fileName = file.getName().toLowerCase();
        long fileSize = file.length();
        
        double iotScore = 0.0;
        
        List<String> iotKeywords = Arrays.asList(
            "sensor", "传感器", "device", "设备", "iot", "物联网",
            "plc", "可编程", "modbus", "opc", "mqtt", "coap",
            "telemetry", "遥测", "monitor", "监控", "readings", "读数",
            "temperature", "温度", "pressure", "压力", "humidity", "湿度",
            "vibration", "振动", "current", "电流", "voltage", "电压",
            "log", "日志", "trace", "追踪", "data", "数据"
        );
        
        for (String keyword : iotKeywords) {
            if (fileName.contains(keyword)) {
                iotScore += 0.1;
                result.addDetectedFeature(keyword);
            }
        }
        
        if (fileType == FileType.LOG || fileType == FileType.DATA) {
            iotScore += 0.3;
        }
        
        if (fileSize < 10 * 1024 * 1024) {
            iotScore += 0.1;
        }
        
        if (fileName.matches(".*\\d{4}[-/]\\d{2}[-/]\\d{2}.*")) {
            iotScore += 0.05;
            result.addDetectedFeature("timestamped");
        }
        
        iotScore = Math.min(iotScore, 1.0);
        
        if (iotScore > 0.3) {
            result.setPrimaryCategory("IoT_Sensor");
            result.setPrimaryConfidence(iotScore);
            result.setIndustry(IndustryType.IOT);
            
            if (iotScore > 0.6) {
                result.setImportance(DataImportance.IMPORTANT);
                result.setRecommendedTier(StorageTier.HOT);
            } else {
                result.setImportance(DataImportance.NORMAL);
                result.setRecommendedTier(StorageTier.WARM);
            }
            
            result.addSecondaryCategory("TimeSeries", iotScore * 0.6);
            result.addSecondaryCategory("Monitoring", iotScore * 0.5);
        }
        
        return result;
    }
}

class GenericClassifier implements ClassificationModel {
    @Override
    public ClassificationResult classify(File file, FileType fileType) throws Exception {
        ClassificationResult result = new ClassificationResult();
        
        result.setPrimaryCategory("General");
        result.setPrimaryConfidence(0.5);
        result.setIndustry(IndustryType.GENERAL);
        result.setImportance(DataImportance.NORMAL);
        result.setRecommendedTier(StorageTier.WARM);
        
        if (fileType == FileType.IMAGE) {
            result.addSecondaryCategory("Media", 0.5);
        } else if (fileType == FileType.VIDEO) {
            result.addSecondaryCategory("Media", 0.6);
        } else if (fileType == FileType.DOCUMENT) {
            result.addSecondaryCategory("Document", 0.7);
        } else if (fileType == FileType.TEXT || fileType == FileType.LOG) {
            result.addSecondaryCategory("Text", 0.6);
        }
        
        return result;
    }
}
