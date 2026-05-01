package com.distributed.server.storage.objectstore;

import com.distributed.server.storage.FileStorageService;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class LocalFileStorageStrategy implements StorageStrategy {
    private static final Logger logger = LogManager.getLogger(LocalFileStorageStrategy.class);
    
    private final String storageRoot;
    private final FileStorageService fileStorageService;
    
    private final AtomicLong totalUploads = new AtomicLong(0);
    private final AtomicLong totalDownloads = new AtomicLong(0);
    private final AtomicLong totalBytesUploaded = new AtomicLong(0);
    private final AtomicLong totalBytesDownloaded = new AtomicLong(0);
    
    private final Map<String, String> objectToPathMap = new ConcurrentHashMap<>();
    private final Map<String, String> pathToObjectMap = new ConcurrentHashMap<>();

    public LocalFileStorageStrategy(String storageRoot, FileStorageService fileStorageService) {
        this.storageRoot = storageRoot;
        this.fileStorageService = fileStorageService;
        
        ensureStorageDirectory();
        logger.info("本地文件存储策略初始化成功: storageRoot=" + storageRoot);
    }

    private void ensureStorageDirectory() {
        Path path = Paths.get(storageRoot);
        if (!Files.exists(path)) {
            try {
                Files.createDirectories(path);
                logger.info("存储目录已创建: " + storageRoot);
            } catch (Exception e) {
                logger.error("创建存储目录失败: " + e.getMessage(), e);
                throw new RuntimeException("创建存储目录失败", e);
            }
        }
    }

    @Override
    public String getStrategyName() {
        return "LocalFileStorage";
    }

    @Override
    public String uploadFile(String localPath, String objectKey) throws Exception {
        File sourceFile = new File(localPath);
        if (!sourceFile.exists() || !sourceFile.isFile()) {
            throw new FileNotFoundException("源文件不存在: " + localPath);
        }
        
        String destPath = getLocalPath(objectKey);
        ensureDirectory(destPath);
        
        Files.copy(sourceFile.toPath(), Paths.get(destPath), StandardCopyOption.REPLACE_EXISTING);
        
        objectToPathMap.put(objectKey, destPath);
        pathToObjectMap.put(destPath, objectKey);
        
        totalUploads.incrementAndGet();
        totalBytesUploaded.addAndGet(sourceFile.length());
        
        logger.info("本地文件上传成功: object=" + objectKey + ", localPath=" + destPath);
        
        return objectKey;
    }

    @Override
    public String uploadStream(InputStream inputStream, String objectKey, long size) throws Exception {
        String destPath = getLocalPath(objectKey);
        ensureDirectory(destPath);
        
        try (OutputStream os = new FileOutputStream(destPath)) {
            byte[] buffer = new byte[8192];
            int read;
            long totalRead = 0;
            while ((read = inputStream.read(buffer)) != -1) {
                os.write(buffer, 0, read);
                totalRead += read;
            }
            
            objectToPathMap.put(objectKey, destPath);
            pathToObjectMap.put(destPath, objectKey);
            
            totalUploads.incrementAndGet();
            totalBytesUploaded.addAndGet(totalRead);
            
            logger.debug("本地流上传成功: object=" + objectKey + ", size=" + totalRead);
            
            return objectKey;
        }
    }

    @Override
    public String uploadBytes(byte[] data, String objectKey) throws Exception {
        return uploadStream(new ByteArrayInputStream(data), objectKey, data.length);
    }

    @Override
    public void downloadFile(String objectKey, String localPath) throws Exception {
        String sourcePath = getLocalPath(objectKey);
        File sourceFile = new File(sourcePath);
        
        if (!sourceFile.exists()) {
            throw new FileNotFoundException("对象不存在: " + objectKey);
        }
        
        ensureDirectory(localPath);
        
        Files.copy(sourceFile.toPath(), Paths.get(localPath), StandardCopyOption.REPLACE_EXISTING);
        
        totalDownloads.incrementAndGet();
        totalBytesDownloaded.addAndGet(sourceFile.length());
        
        logger.info("本地文件下载成功: object=" + objectKey + ", localPath=" + localPath);
    }

    @Override
    public InputStream downloadStream(String objectKey) throws Exception {
        String sourcePath = getLocalPath(objectKey);
        File sourceFile = new File(sourcePath);
        
        if (!sourceFile.exists()) {
            throw new FileNotFoundException("对象不存在: " + objectKey);
        }
        
        totalDownloads.incrementAndGet();
        totalBytesDownloaded.addAndGet(sourceFile.length());
        
        logger.debug("本地流下载成功: object=" + objectKey);
        
        return new FileInputStream(sourceFile);
    }

    @Override
    public byte[] downloadBytes(String objectKey) throws Exception {
        try (InputStream is = downloadStream(objectKey);
             ByteArrayOutputStream bos = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            int read;
            while ((read = is.read(buffer)) != -1) {
                bos.write(buffer, 0, read);
            }
            return bos.toByteArray();
        }
    }

    @Override
    public boolean exists(String objectKey) throws Exception {
        String path = getLocalPath(objectKey);
        return new File(path).exists();
    }

    @Override
    public void deleteObject(String objectKey) throws Exception {
        String path = getLocalPath(objectKey);
        File file = new File(path);
        
        if (file.exists()) {
            if (file.delete()) {
                objectToPathMap.remove(objectKey);
                pathToObjectMap.remove(path);
                logger.info("本地对象已删除: object=" + objectKey + ", path=" + path);
            } else {
                throw new IOException("删除文件失败: " + path);
            }
        }
    }

    @Override
    public List<String> listObjects(String prefix) throws Exception {
        List<String> objects = new ArrayList<>();
        String searchPath = getLocalPath(prefix);
        File dir = new File(searchPath);
        
        if (!dir.exists()) {
            return objects;
        }
        
        if (dir.isDirectory()) {
            listFilesRecursive(dir, prefix, objects);
        } else {
            objects.add(prefix);
        }
        
        return objects;
    }

    private void listFilesRecursive(File dir, String prefix, List<String> objects) {
        File[] files = dir.listFiles();
        if (files == null) {
            return;
        }
        
        for (File file : files) {
            if (file.isDirectory()) {
                listFilesRecursive(file, prefix + "/" + file.getName(), objects);
            } else {
                String objectKey = prefix + "/" + file.getName();
                objects.add(objectKey);
            }
        }
    }

    @Override
    public ObjectInfo getObjectInfo(String objectKey) throws Exception {
        String path = getLocalPath(objectKey);
        File file = new File(path);
        
        if (!file.exists()) {
            throw new FileNotFoundException("对象不存在: " + objectKey);
        }
        
        return new ObjectInfo(
            objectKey,
            file.length(),
            detectContentType(objectKey),
            String.valueOf(file.hashCode()),
            file.lastModified(),
            new HashMap<>()
        );
    }

    @Override
    public String generatePresignedUrl(String objectKey, int expirationSeconds) throws Exception {
        return "local://" + objectKey + "?expires=" + 
            (System.currentTimeMillis() / 1000 + expirationSeconds);
    }

    @Override
    public long getTotalUploads() {
        return totalUploads.get();
    }

    @Override
    public long getTotalDownloads() {
        return totalDownloads.get();
    }

    @Override
    public long getTotalBytesUploaded() {
        return totalBytesUploaded.get();
    }

    @Override
    public long getTotalBytesDownloaded() {
        return totalBytesDownloaded.get();
    }

    @Override
    public void shutdown() {
        objectToPathMap.clear();
        pathToObjectMap.clear();
        logger.info("本地文件存储策略已关闭");
    }

    private String getLocalPath(String objectKey) {
        return storageRoot + File.separator + objectKey;
    }

    private void ensureDirectory(String path) {
        File parentDir = new File(path).getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            parentDir.mkdirs();
        }
    }

    private String detectContentType(String fileName) {
        String extension = getFileExtension(fileName).toLowerCase();
        
        Map<String, String> typeMap = new HashMap<>();
        typeMap.put(".txt", "text/plain");
        typeMap.put(".html", "text/html");
        typeMap.put(".json", "application/json");
        typeMap.put(".xml", "application/xml");
        typeMap.put(".pdf", "application/pdf");
        typeMap.put(".zip", "application/zip");
        typeMap.put(".jpg", "image/jpeg");
        typeMap.put(".jpeg", "image/jpeg");
        typeMap.put(".png", "image/png");
        typeMap.put(".gif", "image/gif");
        typeMap.put(".mp4", "video/mp4");
        typeMap.put(".mp3", "audio/mpeg");
        typeMap.put(".dwg", "application/acad");
        typeMap.put(".dxf", "application/dxf");
        typeMap.put(".stl", "model/stl");
        typeMap.put(".log", "text/plain");
        typeMap.put(".csv", "text/csv");
        
        return typeMap.getOrDefault(extension, "application/octet-stream");
    }

    private String getFileExtension(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        if (dotIndex > 0 && dotIndex < fileName.length() - 1) {
            return fileName.substring(dotIndex);
        }
        return "";
    }

    public String getStorageRoot() {
        return storageRoot;
    }
}
