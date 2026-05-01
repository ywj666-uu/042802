package com.distributed.server.coordination;

import com.distributed.common.coordination.DistributedCoordinationService;
import com.distributed.common.model.FileMetadata;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class DistributedFileIndex {
    private static final Logger logger = LogManager.getLogger(DistributedFileIndex.class);
    
    private static volatile DistributedFileIndex instance;
    
    private final DistributedCoordinationService coordinationService;
    private final ObjectMapper objectMapper = new ObjectMapper();
    
    private final Map<String, FileIndexEntry> localIndex = new ConcurrentHashMap<>();
    private final ReadWriteLock indexLock = new ReentrantReadWriteLock();
    
    private static final String FILE_INDEX_PATH = "/distributed-fs/file-index";
    private static final String FILE_LOCATIONS_PATH = "/distributed-fs/file-locations";
    private static final String FILE_METADATA_PATH = "/distributed-fs/file-metadata";
    
    private final String localNodeId;
    
    private DistributedFileIndex(DistributedCoordinationService coordinationService) {
        this.coordinationService = coordinationService;
        this.localNodeId = coordinationService.getCurrentNodeId();
    }
    
    public static DistributedFileIndex getInstance(DistributedCoordinationService coordinationService) {
        if (instance == null) {
            synchronized (DistributedFileIndex.class) {
                if (instance == null) {
                    instance = new DistributedFileIndex(coordinationService);
                }
            }
        }
        return instance;
    }
    
    public static DistributedFileIndex getInstance() {
        if (instance == null) {
            throw new IllegalStateException("DistributedFileIndex not initialized");
        }
        return instance;
    }
    
    public void registerFile(String fileId, String filePath, FileMetadata metadata) throws Exception {
        indexLock.writeLock().lock();
        try {
            FileIndexEntry entry = new FileIndexEntry();
            entry.setFileId(fileId);
            entry.setFilePath(filePath);
            entry.setFileSize(metadata != null ? metadata.getFileSize() : 0);
            entry.setNodeId(localNodeId);
            entry.setCreateTime(System.currentTimeMillis());
            entry.setUpdateTime(System.currentTimeMillis());
            
            if (metadata != null) {
                entry.setFileName(metadata.getFileName());
                entry.setFileType(metadata.getFileType());
                entry.setChecksum(metadata.getChecksum());
            }
            
            localIndex.put(fileId, entry);
            registerFileToDistributed(fileId, entry, metadata);
            
            logger.info("文件已注册: fileId=" + fileId + ", fileName=" + entry.getFileName());
        } finally {
            indexLock.writeLock().unlock();
        }
    }
    
    public void unregisterFile(String fileId) throws Exception {
        indexLock.writeLock().lock();
        try {
            localIndex.remove(fileId);
            unregisterFileFromDistributed(fileId);
            logger.info("文件已注销: fileId=" + fileId);
        } finally {
            indexLock.writeLock().unlock();
        }
    }
    
    public FileIndexEntry getLocalFile(String fileId) {
        indexLock.readLock().lock();
        try {
            return localIndex.get(fileId);
        } finally {
            indexLock.readLock().unlock();
        }
    }
    
    public List<FileIndexEntry> getAllLocalFiles() {
        indexLock.readLock().lock();
        try {
            return new ArrayList<>(localIndex.values());
        } finally {
            indexLock.readLock().unlock();
        }
    }
    
    public List<String> findFileLocations(String fileId) throws Exception {
        String locationsPath = FILE_LOCATIONS_PATH + "/" + fileId;
        if (!coordinationService.pathExists(locationsPath)) {
            return Collections.emptyList();
        }
        
        return coordinationService.getChildren(locationsPath);
    }
    
    public FileMetadata getFileMetadata(String fileId) throws Exception {
        String metadataPath = FILE_METADATA_PATH + "/" + fileId;
        if (!coordinationService.pathExists(metadataPath)) {
            return null;
        }
        
        byte[] data = coordinationService.getData(metadataPath);
        if (data == null || data.length == 0) {
            return null;
        }
        
        return objectMapper.readValue(data, FileMetadata.class);
    }
    
    public void updateFileMetadata(String fileId, FileMetadata metadata) throws Exception {
        String metadataPath = FILE_METADATA_PATH + "/" + fileId;
        byte[] data = objectMapper.writeValueAsBytes(metadata);
        coordinationService.setData(metadataPath, data);
    }
    
    public List<FileIndexEntry> getDistributedFiles() throws Exception {
        List<FileIndexEntry> allFiles = new ArrayList<>();
        
        if (!coordinationService.pathExists(FILE_INDEX_PATH)) {
            return allFiles;
        }
        
        List<String> fileIds = coordinationService.getChildren(FILE_INDEX_PATH);
        for (String fileId : fileIds) {
            String filePath = FILE_INDEX_PATH + "/" + fileId;
            try {
                byte[] data = coordinationService.getData(filePath);
                if (data != null && data.length > 0) {
                    FileIndexEntry entry = objectMapper.readValue(data, FileIndexEntry.class);
                    allFiles.add(entry);
                }
            } catch (Exception e) {
                logger.warn("读取文件索引失败: " + fileId, e);
            }
        }
        
        return allFiles;
    }
    
    public void syncWithDistributed() throws Exception {
        logger.info("开始与分布式索引同步...");
        
        List<String> remoteFileIds = coordinationService.getChildren(FILE_INDEX_PATH);
        Set<String> localFileIds = new HashSet<>(localIndex.keySet());
        
        for (String fileId : localFileIds) {
            FileIndexEntry entry = localIndex.get(fileId);
            if (entry != null) {
                String remotePath = FILE_INDEX_PATH + "/" + fileId;
                if (!coordinationService.pathExists(remotePath)) {
                    registerFileToDistributed(fileId, entry, null);
                    logger.debug("同步本地文件到分布式: " + fileId);
                }
            }
        }
        
        logger.info("分布式索引同步完成");
    }
    
    private void registerFileToDistributed(String fileId, FileIndexEntry entry, FileMetadata metadata) throws Exception {
        String indexPath = FILE_INDEX_PATH + "/" + fileId;
        byte[] indexData = objectMapper.writeValueAsBytes(entry);
        coordinationService.createPath(indexPath, indexData);
        
        String locationsPath = FILE_LOCATIONS_PATH + "/" + fileId + "/" + localNodeId;
        String locationData = entry.getFilePath();
        coordinationService.createEphemeralPath(locationsPath, locationData.getBytes());
        
        if (metadata != null) {
            String metadataPath = FILE_METADATA_PATH + "/" + fileId;
            if (!coordinationService.pathExists(metadataPath)) {
                byte[] metaData = objectMapper.writeValueAsBytes(metadata);
                coordinationService.createPath(metadataPath, metaData);
            }
        }
    }
    
    private void unregisterFileFromDistributed(String fileId) throws Exception {
        String locationsPath = FILE_LOCATIONS_PATH + "/" + fileId + "/" + localNodeId;
        if (coordinationService.pathExists(locationsPath)) {
            coordinationService.deletePath(locationsPath);
        }
        
        String fileLocationsPath = FILE_LOCATIONS_PATH + "/" + fileId;
        List<String> remainingLocations = coordinationService.getChildren(fileLocationsPath);
        if (remainingLocations.isEmpty()) {
            String indexPath = FILE_INDEX_PATH + "/" + fileId;
            if (coordinationService.pathExists(indexPath)) {
                coordinationService.deletePath(indexPath);
            }
            
            String metadataPath = FILE_METADATA_PATH + "/" + fileId;
            if (coordinationService.pathExists(metadataPath)) {
                coordinationService.deletePath(metadataPath);
            }
            
            if (coordinationService.pathExists(fileLocationsPath)) {
                coordinationService.deletePath(fileLocationsPath);
            }
        }
    }
    
    public static class FileIndexEntry implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        
        private String fileId;
        private String fileName;
        private String filePath;
        private String fileType;
        private long fileSize;
        private String checksum;
        private String nodeId;
        private long createTime;
        private long updateTime;
        private long accessTime;
        private int accessCount;
        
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
        
        public String getFilePath() {
            return filePath;
        }
        
        public void setFilePath(String filePath) {
            this.filePath = filePath;
        }
        
        public String getFileType() {
            return fileType;
        }
        
        public void setFileType(String fileType) {
            this.fileType = fileType;
        }
        
        public long getFileSize() {
            return fileSize;
        }
        
        public void setFileSize(long fileSize) {
            this.fileSize = fileSize;
        }
        
        public String getChecksum() {
            return checksum;
        }
        
        public void setChecksum(String checksum) {
            this.checksum = checksum;
        }
        
        public String getNodeId() {
            return nodeId;
        }
        
        public void setNodeId(String nodeId) {
            this.nodeId = nodeId;
        }
        
        public long getCreateTime() {
            return createTime;
        }
        
        public void setCreateTime(long createTime) {
            this.createTime = createTime;
        }
        
        public long getUpdateTime() {
            return updateTime;
        }
        
        public void setUpdateTime(long updateTime) {
            this.updateTime = updateTime;
        }
        
        public long getAccessTime() {
            return accessTime;
        }
        
        public void setAccessTime(long accessTime) {
            this.accessTime = accessTime;
        }
        
        public int getAccessCount() {
            return accessCount;
        }
        
        public void setAccessCount(int accessCount) {
            this.accessCount = accessCount;
        }
        
        public void incrementAccessCount() {
            this.accessCount++;
            this.accessTime = System.currentTimeMillis();
        }
    }
}
