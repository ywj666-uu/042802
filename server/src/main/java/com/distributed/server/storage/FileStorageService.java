package com.distributed.server.storage;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class FileStorageService {
    private static final Logger logger = LogManager.getLogger(FileStorageService.class);
    
    private static volatile FileStorageService instance;
    
    private final String storageRoot;
    private final int defaultBlockSize;
    private final int cacheCapacity;
    private final int cacheTtlMinutes;
    
    private final ConcurrentHashMap<String, FileCacheEntry> fileCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ReadWriteLock> fileLocks = new ConcurrentHashMap<>();
    private final AtomicInteger cacheHits = new AtomicInteger(0);
    private final AtomicInteger cacheMisses = new AtomicInteger(0);
    
    public static FileStorageService getInstance() {
        if (instance == null) {
            throw new IllegalStateException("FileStorageService not initialized. Call initialize() first.");
        }
        return instance;
    }
    
    public static synchronized FileStorageService initialize(String storageRoot, int defaultBlockSize, 
                                                              int cacheCapacity, int cacheTtlMinutes) {
        if (instance != null) {
            return instance;
        }
        instance = new FileStorageService(storageRoot, defaultBlockSize, cacheCapacity, cacheTtlMinutes);
        return instance;
    }
    
    public static synchronized FileStorageService initialize(String storageRoot) {
        return initialize(storageRoot, 65536, 100, 30);
    }
    
    public static boolean isInitialized() {
        return instance != null;
    }

    private FileStorageService(String storageRoot, int defaultBlockSize, int cacheCapacity, int cacheTtlMinutes) {
        this.storageRoot = storageRoot;
        this.defaultBlockSize = defaultBlockSize;
        this.cacheCapacity = cacheCapacity;
        this.cacheTtlMinutes = cacheTtlMinutes;
        initializeStorage();
    }

    private void initializeStorage() {
        Path path = Paths.get(storageRoot);
        if (!Files.exists(path)) {
            try {
                Files.createDirectories(path);
                logger.info("文件存储目录已创建: " + storageRoot);
            } catch (Exception e) {
                logger.error("创建存储目录失败: " + e.getMessage(), e);
            }
        }
    }

    public String getUserStoragePath(String userId) {
        return storageRoot + File.separator + userId;
    }

    public void ensureUserDirectory(String userId) {
        String userPath = getUserStoragePath(userId);
        Path path = Paths.get(userPath);
        if (!Files.exists(path)) {
            try {
                Files.createDirectories(path);
                logger.debug("用户存储目录已创建: " + userPath);
            } catch (Exception e) {
                logger.error("创建用户目录失败: " + e.getMessage(), e);
            }
        }
    }

    public String generateFilePath(String userId, String fileName) {
        ensureUserDirectory(userId);
        return getUserStoragePath(userId) + File.separator + generateUniqueFileName(userId, fileName);
    }

    private String generateUniqueFileName(String userId, String fileName) {
        String baseName = fileName;
        String extension = "";
        
        int dotIndex = fileName.lastIndexOf('.');
        if (dotIndex > 0) {
            baseName = fileName.substring(0, dotIndex);
            extension = fileName.substring(dotIndex);
        }
        
        File testFile = new File(getUserStoragePath(userId) + File.separator + fileName);
        if (!testFile.exists()) {
            return fileName;
        }
        
        int counter = 1;
        while (true) {
            String newName = baseName + "(" + counter + ")" + extension;
            testFile = new File(getUserStoragePath(userId) + File.separator + newName);
            if (!testFile.exists()) {
                return newName;
            }
            counter++;
        }
    }

    public ReadWriteLock getFileLock(String filePath) {
        return fileLocks.computeIfAbsent(filePath, k -> new ReentrantReadWriteLock());
    }

    public boolean exists(String filePath) {
        return new File(filePath).exists();
    }

    public long getFileSize(String filePath) {
        File file = new File(filePath);
        return file.exists() ? file.length() : 0;
    }

    public RandomAccessFile getRandomAccessFile(String filePath, String mode) throws FileNotFoundException {
        return new RandomAccessFile(filePath, mode);
    }

    public InputStream getInputStream(String filePath) throws FileNotFoundException {
        return new FileInputStream(filePath);
    }

    public OutputStream getOutputStream(String filePath) throws FileNotFoundException {
        return new FileOutputStream(filePath);
    }

    public boolean copyFile(String sourcePath, String destPath) throws IOException {
        File source = new File(sourcePath);
        File dest = new File(destPath);
        
        if (!source.exists()) {
            return false;
        }
        
        File parentDir = dest.getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            parentDir.mkdirs();
        }
        
        try (FileChannel sourceChannel = new FileInputStream(source).getChannel();
             FileChannel destChannel = new FileOutputStream(dest).getChannel()) {
            
            destChannel.transferFrom(sourceChannel, 0, sourceChannel.size());
            return true;
        }
    }

    public boolean moveFile(String sourcePath, String destPath) {
        File source = new File(sourcePath);
        File dest = new File(destPath);
        
        File parentDir = dest.getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            parentDir.mkdirs();
        }
        
        if (dest.exists()) {
            dest.delete();
        }
        
        return source.renameTo(dest);
    }

    public boolean deleteFile(String filePath) {
        File file = new File(filePath);
        if (file.exists()) {
            boolean deleted = file.delete();
            if (deleted) {
                fileCache.remove(filePath);
                logger.debug("文件已删除: " + filePath);
            }
            return deleted;
        }
        return true;
    }

    public byte[] readBlock(String filePath, long offset, int length) throws IOException {
        File file = new File(filePath);
        if (!file.exists()) {
            throw new FileNotFoundException("文件不存在: " + filePath);
        }

        if (cacheCapacity > 0) {
            byte[] cachedData = getFromCache(filePath, offset, length);
            if (cachedData != null) {
                cacheHits.incrementAndGet();
                return cachedData;
            }
            cacheMisses.incrementAndGet();
        }

        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            if (offset >= file.length()) {
                throw new IOException("偏移量超出文件范围");
            }
            
            raf.seek(offset);
            
            int actualLength = (int) Math.min(length, file.length() - offset);
            byte[] data = new byte[actualLength];
            raf.readFully(data);
            
            if (cacheCapacity > 0 && actualLength <= 64 * 1024) {
                addToCache(filePath, offset, data);
            }
            
            return data;
        }
    }

    public void writeBlock(String filePath, long offset, byte[] data) throws IOException {
        writeBlock(filePath, offset, data, 0, data.length);
    }

    public void writeBlock(String filePath, long offset, byte[] data, int off, int len) throws IOException {
        File file = new File(filePath);
        
        File parentDir = file.getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            parentDir.mkdirs();
        }
        
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.seek(offset);
            raf.write(data, off, len);
            
            fileCache.remove(filePath);
        }
    }

    public FileTransferInfo prepareFileTransfer(String filePath, int blockSize) throws IOException {
        File file = new File(filePath);
        if (!file.exists()) {
            throw new FileNotFoundException("文件不存在: " + filePath);
        }
        
        long fileSize = file.length();
        int actualBlockSize = blockSize > 0 ? blockSize : this.defaultBlockSize;
        int totalBlocks = (int) Math.ceil((double) fileSize / actualBlockSize);
        
        return new FileTransferInfo(filePath, fileSize, actualBlockSize, totalBlocks);
    }

    public FileBlock readFileBlock(String filePath, int blockNumber, int blockSize) throws IOException {
        long offset = (long) blockNumber * blockSize;
        File file = new File(filePath);
        
        if (!file.exists()) {
            throw new FileNotFoundException("文件不存在: " + filePath);
        }
        
        int actualBlockSize = (int) Math.min(blockSize, file.length() - offset);
        if (actualBlockSize <= 0) {
            throw new IOException("块号超出范围");
        }
        
        byte[] data = readBlock(filePath, offset, actualBlockSize);
        
        boolean isLast = (blockNumber + 1) * blockSize >= file.length();
        
        return new FileBlock(blockNumber, actualBlockSize, data, isLast);
    }

    public void writeFileBlock(String filePath, int blockNumber, byte[] data, int blockSize) throws IOException {
        long offset = (long) blockNumber * blockSize;
        writeBlock(filePath, offset, data);
    }

    public void verifyFileIntegrity(String filePath, long expectedSize) throws IOException {
        File file = new File(filePath);
        if (!file.exists()) {
            throw new IOException("文件不存在: " + filePath);
        }
        
        if (file.length() != expectedSize) {
            throw new IOException("文件大小不匹配: 期望=" + expectedSize + ", 实际=" + file.length());
        }
    }

    private byte[] getFromCache(String filePath, long offset, int length) {
        FileCacheEntry entry = fileCache.get(filePath);
        if (entry == null) {
            return null;
        }
        
        if (System.currentTimeMillis() - entry.timestamp > cacheTtlMinutes * 60 * 1000L) {
            fileCache.remove(filePath);
            return null;
        }
        
        if (offset != entry.offset || length != entry.data.length) {
            return null;
        }
        
        return entry.data.clone();
    }

    private void addToCache(String filePath, long offset, byte[] data) {
        if (fileCache.size() >= cacheCapacity) {
            evictOldestCacheEntry();
        }
        
        fileCache.put(filePath, new FileCacheEntry(offset, data));
    }

    private void evictOldestCacheEntry() {
        String oldestKey = null;
        long oldestTime = Long.MAX_VALUE;
        
        for (java.util.Map.Entry<String, FileCacheEntry> entry : fileCache.entrySet()) {
            if (entry.getValue().timestamp < oldestTime) {
                oldestTime = entry.getValue().timestamp;
                oldestKey = entry.getKey();
            }
        }
        
        if (oldestKey != null) {
            fileCache.remove(oldestKey);
        }
    }

    public void clearCache() {
        fileCache.clear();
        cacheHits.set(0);
        cacheMisses.set(0);
        logger.info("文件缓存已清空");
    }

    public double getCacheHitRate() {
        int total = cacheHits.get() + cacheMisses.get();
        if (total == 0) {
            return 0.0;
        }
        return (double) cacheHits.get() / total * 100;
    }

    public int getCacheSize() {
        return fileCache.size();
    }

    private static class FileCacheEntry {
        final long offset;
        final byte[] data;
        final long timestamp;

        FileCacheEntry(long offset, byte[] data) {
            this.offset = offset;
            this.data = data;
            this.timestamp = System.currentTimeMillis();
        }
    }

    public static class FileTransferInfo {
        private final String filePath;
        private final long fileSize;
        private final int blockSize;
        private final int totalBlocks;

        public FileTransferInfo(String filePath, long fileSize, int blockSize, int totalBlocks) {
            this.filePath = filePath;
            this.fileSize = fileSize;
            this.blockSize = blockSize;
            this.totalBlocks = totalBlocks;
        }

        public String getFilePath() {
            return filePath;
        }

        public long getFileSize() {
            return fileSize;
        }

        public int getBlockSize() {
            return blockSize;
        }

        public int getTotalBlocks() {
            return totalBlocks;
        }
    }

    public static class FileBlock {
        private final int blockNumber;
        private final int length;
        private final byte[] data;
        private final boolean isLast;
        private long checksum;

        public FileBlock(int blockNumber, int length, byte[] data, boolean isLast) {
            this.blockNumber = blockNumber;
            this.length = length;
            this.data = data;
            this.isLast = isLast;
            this.checksum = calculateChecksum();
        }

        private long calculateChecksum() {
            long checksum = 0;
            for (byte b : data) {
                checksum += (b & 0xFF);
            }
            return checksum;
        }

        public boolean validate() {
            return calculateChecksum() == checksum;
        }

        public int getBlockNumber() {
            return blockNumber;
        }

        public int getLength() {
            return length;
        }

        public byte[] getData() {
            return data;
        }

        public boolean isLast() {
            return isLast;
        }

        public long getChecksum() {
            return checksum;
        }

        public void setChecksum(long checksum) {
            this.checksum = checksum;
        }
    }

    public static class FileTransferProgress {
        private final String filePath;
        private final long fileSize;
        private final int totalBlocks;
        private final int blockSize;
        private final ConcurrentHashMap<Integer, Boolean> receivedBlocks = new ConcurrentHashMap<>();
        private long transferredSize = 0;

        public FileTransferProgress(String filePath, long fileSize, int totalBlocks, int blockSize) {
            this.filePath = filePath;
            this.fileSize = fileSize;
            this.totalBlocks = totalBlocks;
            this.blockSize = blockSize;
        }

        public synchronized void markBlockReceived(int blockNumber) {
            if (receivedBlocks.put(blockNumber, true) == null) {
                transferredSize += blockSize;
            }
        }

        public boolean isBlockReceived(int blockNumber) {
            return receivedBlocks.containsKey(blockNumber);
        }

        public int getReceivedCount() {
            return receivedBlocks.size();
        }

        public int getProgressPercent() {
            if (totalBlocks == 0) {
                return 0;
            }
            return (int) ((double) receivedBlocks.size() / totalBlocks * 100);
        }

        public boolean isComplete() {
            return receivedBlocks.size() >= totalBlocks;
        }

        public String getFilePath() {
            return filePath;
        }

        public long getFileSize() {
            return fileSize;
        }

        public int getTotalBlocks() {
            return totalBlocks;
        }

        public int getBlockSize() {
            return blockSize;
        }

        public long getTransferredSize() {
            return transferredSize;
        }

        public void setTransferredSize(long transferredSize) {
            this.transferredSize = transferredSize;
        }
        
        public Set<Integer> getMissingBlocks() {
            Set<Integer> missing = new HashSet<>();
            for (int i = 0; i < totalBlocks; i++) {
                if (!receivedBlocks.containsKey(i)) {
                    missing.add(i);
                }
            }
            return missing;
        }
    }
    
    public FileStreamReader createFileStreamReader(String filePath, int blockSize) throws IOException {
        return new FileStreamReader(filePath, blockSize);
    }
    
    public FileStreamWriter createFileStreamWriter(String filePath, long fileSize, int blockSize) throws IOException {
        return new FileStreamWriter(filePath, fileSize, blockSize);
    }
    
    public class FileStreamReader implements Closeable {
        private final String filePath;
        private final int blockSize;
        private final long fileSize;
        private final int totalBlocks;
        private RandomAccessFile raf;
        private int currentBlock = 0;
        private boolean closed = false;
        
        public FileStreamReader(String filePath, int blockSize) throws IOException {
            this.filePath = filePath;
            this.blockSize = blockSize > 0 ? blockSize : defaultBlockSize;
            
            File file = new File(filePath);
            if (!file.exists()) {
                throw new FileNotFoundException("文件不存在: " + filePath);
            }
            
            this.fileSize = file.length();
            this.totalBlocks = (int) Math.ceil((double) fileSize / this.blockSize);
            this.raf = new RandomAccessFile(file, "r");
            
            logger.debug("FileStreamReader 创建成功: filePath=" + filePath + 
                ", fileSize=" + fileSize + 
                ", blockSize=" + this.blockSize + 
                ", totalBlocks=" + totalBlocks);
        }
        
        public FileBlock readNextBlock() throws IOException {
            if (closed) {
                throw new IOException("流已关闭");
            }
            
            if (currentBlock >= totalBlocks) {
                return null;
            }
            
            FileBlock block = readFileBlock(filePath, currentBlock, blockSize);
            currentBlock++;
            
            return block;
        }
        
        public FileBlock readBlock(int blockNumber) throws IOException {
            if (closed) {
                throw new IOException("流已关闭");
            }
            
            if (blockNumber < 0 || blockNumber >= totalBlocks) {
                throw new IOException("块号超出范围: " + blockNumber);
            }
            
            return readFileBlock(filePath, blockNumber, blockSize);
        }
        
        public void skipToBlock(int blockNumber) {
            if (blockNumber < 0) {
                blockNumber = 0;
            }
            if (blockNumber > totalBlocks) {
                blockNumber = totalBlocks;
            }
            this.currentBlock = blockNumber;
        }
        
        public boolean hasNext() {
            return currentBlock < totalBlocks;
        }
        
        public int getCurrentBlock() {
            return currentBlock;
        }
        
        public int getTotalBlocks() {
            return totalBlocks;
        }
        
        public long getFileSize() {
            return fileSize;
        }
        
        public int getBlockSize() {
            return blockSize;
        }
        
        public String getFilePath() {
            return filePath;
        }
        
        @Override
        public void close() throws IOException {
            if (!closed && raf != null) {
                raf.close();
                closed = true;
                logger.debug("FileStreamReader 已关闭: filePath=" + filePath);
            }
        }
        
        public void forEach(Consumer<FileBlock> consumer) throws IOException {
            FileBlock block;
            while ((block = readNextBlock()) != null) {
                consumer.accept(block);
            }
        }
    }
    
    public class FileStreamWriter implements Closeable {
        private final String filePath;
        private final long expectedFileSize;
        private final int blockSize;
        private final int totalBlocks;
        private RandomAccessFile raf;
        private final Set<Integer> receivedBlocks = ConcurrentHashMap.newKeySet();
        private boolean closed = false;
        
        public FileStreamWriter(String filePath, long expectedFileSize, int blockSize) throws IOException {
            this.filePath = filePath;
            this.expectedFileSize = expectedFileSize;
            this.blockSize = blockSize > 0 ? blockSize : defaultBlockSize;
            this.totalBlocks = (int) Math.ceil((double) expectedFileSize / this.blockSize);
            
            File file = new File(filePath);
            File parentDir = file.getParentFile();
            if (parentDir != null && !parentDir.exists()) {
                parentDir.mkdirs();
            }
            
            this.raf = new RandomAccessFile(file, "rw");
            
            logger.debug("FileStreamWriter 创建成功: filePath=" + filePath + 
                ", expectedFileSize=" + expectedFileSize + 
                ", blockSize=" + this.blockSize + 
                ", totalBlocks=" + totalBlocks);
        }
        
        public void writeBlock(FileBlock block) throws IOException {
            if (closed) {
                throw new IOException("流已关闭");
            }
            
            if (block == null) {
                throw new IOException("块数据为空");
            }
            
            if (receivedBlocks.contains(block.getBlockNumber())) {
                logger.debug("块已存在，跳过写入: blockNumber=" + block.getBlockNumber());
                return;
            }
            
            writeFileBlock(filePath, block.getBlockNumber(), block.getData(), blockSize);
            receivedBlocks.add(block.getBlockNumber());
            
            logger.trace("写入块成功: blockNumber=" + block.getBlockNumber() + 
                ", size=" + block.getLength());
        }
        
        public void writeBlock(int blockNumber, byte[] data) throws IOException {
            FileBlock block = new FileBlock(blockNumber, data.length, data, 
                (blockNumber + 1) * blockSize >= expectedFileSize);
            writeBlock(block);
        }
        
        public boolean isBlockReceived(int blockNumber) {
            return receivedBlocks.contains(blockNumber);
        }
        
        public int getReceivedBlockCount() {
            return receivedBlocks.size();
        }
        
        public int getTotalBlocks() {
            return totalBlocks;
        }
        
        public long getExpectedFileSize() {
            return expectedFileSize;
        }
        
        public int getBlockSize() {
            return blockSize;
        }
        
        public String getFilePath() {
            return filePath;
        }
        
        public int getProgress() {
            if (totalBlocks == 0) {
                return 0;
            }
            return (int) ((double) receivedBlocks.size() / totalBlocks * 100);
        }
        
        public boolean isComplete() {
            return receivedBlocks.size() >= totalBlocks;
        }
        
        public Set<Integer> getMissingBlocks() {
            Set<Integer> missing = new HashSet<>();
            for (int i = 0; i < totalBlocks; i++) {
                if (!receivedBlocks.contains(i)) {
                    missing.add(i);
                }
            }
            return missing;
        }
        
        public int getNextMissingBlock() {
            for (int i = 0; i < totalBlocks; i++) {
                if (!receivedBlocks.contains(i)) {
                    return i;
                }
            }
            return -1;
        }
        
        public void verifyFile() throws IOException {
            close();
            
            File file = new File(filePath);
            if (!file.exists()) {
                throw new IOException("文件不存在: " + filePath);
            }
            
            if (file.length() != expectedFileSize) {
                throw new IOException("文件大小不匹配: 期望=" + expectedFileSize + 
                    ", 实际=" + file.length());
            }
            
            logger.info("文件验证通过: filePath=" + filePath + ", size=" + file.length());
        }
        
        @Override
        public void close() throws IOException {
            if (!closed && raf != null) {
                raf.close();
                closed = true;
                logger.debug("FileStreamWriter 已关闭: filePath=" + filePath);
            }
        }
    }
    
    public NetworkTransferContext createNetworkTransferContext(
            String transferId, 
            String filePath, 
            TransferDirection direction,
            long fileSize,
            int blockSize) throws IOException {
        
        return new NetworkTransferContext(
            transferId, 
            filePath, 
            direction, 
            fileSize, 
            blockSize
        );
    }
    
    public class NetworkTransferContext {
        private final String transferId;
        private final String filePath;
        private final TransferDirection direction;
        private final long fileSize;
        private final int blockSize;
        private final int totalBlocks;
        private FileStreamReader reader;
        private FileStreamWriter writer;
        private final Set<Integer> receivedBlocks = ConcurrentHashMap.newKeySet();
        private final Set<Integer> ackedBlocks = ConcurrentHashMap.newKeySet();
        private int lastAckedBlock = -1;
        private long lastActivityTime;
        private boolean paused = false;
        private boolean cancelled = false;
        
        public NetworkTransferContext(String transferId, String filePath, 
                                      TransferDirection direction,
                                      long fileSize, int blockSize) throws IOException {
            this.transferId = transferId;
            this.filePath = filePath;
            this.direction = direction;
            this.fileSize = fileSize;
            this.blockSize = blockSize > 0 ? blockSize : defaultBlockSize;
            this.totalBlocks = (int) Math.ceil((double) fileSize / this.blockSize);
            this.lastActivityTime = System.currentTimeMillis();
            
            if (direction == TransferDirection.SEND) {
                this.reader = createFileStreamReader(filePath, this.blockSize);
            } else {
                this.writer = createFileStreamWriter(filePath, fileSize, this.blockSize);
            }
            
            logger.info("NetworkTransferContext 创建成功: transferId=" + transferId + 
                ", direction=" + direction + 
                ", filePath=" + filePath + 
                ", fileSize=" + fileSize);
        }
        
        public FileStorageService.FileBlock getNextBlockToSend() throws IOException {
            if (direction != TransferDirection.SEND || reader == null) {
                return null;
            }
            
            if (paused || cancelled) {
                return null;
            }
            
            int nextBlock = lastAckedBlock + 1;
            while (nextBlock < totalBlocks && ackedBlocks.contains(nextBlock)) {
                nextBlock++;
            }
            
            if (nextBlock >= totalBlocks) {
                return null;
            }
            
            FileBlock block = reader.readBlock(nextBlock);
            lastActivityTime = System.currentTimeMillis();
            
            return block;
        }
        
        public void markBlockAcked(int blockNumber) {
            ackedBlocks.add(blockNumber);
            if (blockNumber > lastAckedBlock) {
                lastAckedBlock = blockNumber;
            }
            lastActivityTime = System.currentTimeMillis();
        }
        
        public void receiveBlock(FileBlock block) throws IOException {
            if (direction != TransferDirection.RECEIVE || writer == null) {
                return;
            }
            
            if (paused || cancelled) {
                return;
            }
            
            writer.writeBlock(block);
            receivedBlocks.add(block.getBlockNumber());
            lastActivityTime = System.currentTimeMillis();
        }
        
        public boolean isTransferComplete() {
            if (direction == TransferDirection.SEND) {
                return ackedBlocks.size() >= totalBlocks;
            } else {
                return receivedBlocks.size() >= totalBlocks;
            }
        }
        
        public int getProgress() {
            if (direction == TransferDirection.SEND) {
                return ackedBlocks.size() * 100 / Math.max(totalBlocks, 1);
            } else {
                return receivedBlocks.size() * 100 / Math.max(totalBlocks, 1);
            }
        }
        
        public long getTimeSinceLastActivity() {
            return System.currentTimeMillis() - lastActivityTime;
        }
        
        public void pause() {
            this.paused = true;
        }
        
        public void resume() {
            this.paused = false;
            this.lastActivityTime = System.currentTimeMillis();
        }
        
        public void cancel() {
            this.cancelled = true;
            try {
                close();
            } catch (IOException e) {
                logger.warn("关闭传输上下文时出错: " + e.getMessage());
            }
        }
        
        public void close() throws IOException {
            if (reader != null) {
                reader.close();
            }
            if (writer != null) {
                writer.close();
            }
            logger.info("NetworkTransferContext 已关闭: transferId=" + transferId);
        }
        
        public String getTransferId() {
            return transferId;
        }
        
        public String getFilePath() {
            return filePath;
        }
        
        public TransferDirection getDirection() {
            return direction;
        }
        
        public long getFileSize() {
            return fileSize;
        }
        
        public int getBlockSize() {
            return blockSize;
        }
        
        public int getTotalBlocks() {
            return totalBlocks;
        }
        
        public int getLastAckedBlock() {
            return lastAckedBlock;
        }
        
        public boolean isPaused() {
            return paused;
        }
        
        public boolean isCancelled() {
            return cancelled;
        }
    }
    
    public enum TransferDirection {
        SEND("发送"),
        RECEIVE("接收");
        
        private final String description;
        
        TransferDirection(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }
    
    public synchronized void shutdown() {
        clearCache();
        fileLocks.clear();
        instance = null;
        logger.info("FileStorageService 已关闭");
    }
    
    public String getStorageRoot() {
        return storageRoot;
    }
    
    public int getDefaultBlockSize() {
        return defaultBlockSize;
    }
    
    public int getCacheCapacity() {
        return cacheCapacity;
    }
}
