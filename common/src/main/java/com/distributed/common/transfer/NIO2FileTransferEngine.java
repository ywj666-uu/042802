package com.distributed.common.transfer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class NIO2FileTransferEngine {
    private static final Logger logger = LogManager.getLogger(NIO2FileTransferEngine.class);
    
    private static volatile NIO2FileTransferEngine instance;
    
    private final Map<String, FileChannel> openChannels = new ConcurrentHashMap<>();
    private final Map<String, ReadWriteLock> fileLocks = new ConcurrentHashMap<>();
    
    private final int defaultBufferSize = 64 * 1024;
    
    private NIO2FileTransferEngine() {
    }
    
    public static NIO2FileTransferEngine getInstance() {
        if (instance == null) {
            synchronized (NIO2FileTransferEngine.class) {
                if (instance == null) {
                    instance = new NIO2FileTransferEngine();
                }
            }
        }
        return instance;
    }
    
    public FileChannel openChannel(Path path, boolean forWrite) throws IOException {
        String pathKey = path.toString();
        ReadWriteLock lock = getFileLock(pathKey);
        
        if (forWrite) {
            lock.writeLock().lock();
        } else {
            lock.readLock().lock();
        }
        
        try {
            if (openChannels.containsKey(pathKey)) {
                FileChannel existing = openChannels.get(pathKey);
                if (existing.isOpen()) {
                    return existing;
                }
            }
            
            Set<OpenOption> options;
            if (forWrite) {
                options = Set.of(
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE
                );
            } else {
                options = Set.of(StandardOpenOption.READ);
            }
            
            FileChannel channel = FileChannel.open(path, options);
            openChannels.put(pathKey, channel);
            
            logger.trace("FileChannel已打开: " + path + " (forWrite=" + forWrite + ")");
            return channel;
            
        } catch (Exception e) {
            if (forWrite) {
                lock.writeLock().unlock();
            } else {
                lock.readLock().unlock();
            }
            throw e;
        }
    }
    
    public void closeChannel(Path path) {
        String pathKey = path.toString();
        FileChannel channel = openChannels.remove(pathKey);
        
        if (channel != null) {
            try {
                channel.close();
                logger.trace("FileChannel已关闭: " + path);
            } catch (IOException e) {
                logger.warn("关闭FileChannel失败: " + path, e);
            } finally {
                ReadWriteLock lock = fileLocks.remove(pathKey);
                if (lock != null) {
                    lock.writeLock().unlock();
                }
            }
        }
    }
    
    public FileBlockTransferAdapter.FileBlock readBlock(Path path, long offset, int length) throws IOException {
        String pathKey = path.toString();
        ReadWriteLock lock = getFileLock(pathKey);
        lock.readLock().lock();
        
        try {
            FileChannel channel = openChannel(path, false);
            
            long fileSize = channel.size();
            if (offset >= fileSize) {
                throw new IOException("偏移量超出文件范围: offset=" + offset + ", fileSize=" + fileSize);
            }
            
            int actualLength = (int) Math.min(length, fileSize - offset);
            ByteBuffer buffer = ByteBuffer.allocateDirect(actualLength);
            
            int bytesRead = channel.read(buffer, offset);
            if (bytesRead != actualLength) {
                throw new IOException("读取不完整: expected=" + actualLength + ", actual=" + bytesRead);
            }
            
            buffer.flip();
            byte[] data = new byte[actualLength];
            buffer.get(data);
            
            int blockNumber = (int) (offset / length);
            int totalBlocks = (int) Math.ceil((double) fileSize / length);
            boolean isLast = (offset + actualLength) >= fileSize;
            
            return new FileBlockTransferAdapter.FileBlock(
                blockNumber,
                totalBlocks,
                offset,
                actualLength,
                data,
                isLast
            );
            
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public int writeBlock(Path path, long offset, FileBlockTransferAdapter.FileBlock block) throws IOException {
        return writeBlock(path, offset, block.getData(), 0, block.getDataLength());
    }
    
    public int writeBlock(Path path, long offset, byte[] data, int off, int len) throws IOException {
        String pathKey = path.toString();
        ReadWriteLock lock = getFileLock(pathKey);
        lock.writeLock().lock();
        
        try {
            FileChannel channel = openChannel(path, true);
            
            ByteBuffer buffer = ByteBuffer.allocateDirect(len);
            buffer.put(data, off, len);
            buffer.flip();
            
            int bytesWritten = channel.write(buffer, offset);
            
            logger.trace("写入块: offset=" + offset + ", length=" + bytesWritten);
            
            return bytesWritten;
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public long transferFrom(Path sourcePath, Path destPath) throws IOException {
        return transferFrom(sourcePath, destPath, 0, Long.MAX_VALUE);
    }
    
    public long transferFrom(Path sourcePath, Path destPath, long position, long count) throws IOException {
        String sourceKey = sourcePath.toString();
        String destKey = destPath.toString();
        
        ReadWriteLock sourceLock = getFileLock(sourceKey);
        ReadWriteLock destLock = getFileLock(destKey);
        
        sourceLock.readLock().lock();
        destLock.writeLock().lock();
        
        try (FileChannel sourceChannel = FileChannel.open(sourcePath, StandardOpenOption.READ);
             FileChannel destChannel = FileChannel.open(destPath, 
                 StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            
            if (position == 0 && count == Long.MAX_VALUE) {
                long totalTransferred = 0;
                long size = sourceChannel.size();
                
                while (totalTransferred < size) {
                    long transferred = destChannel.transferFrom(sourceChannel, totalTransferred, size - totalTransferred);
                    if (transferred <= 0) {
                        break;
                    }
                    totalTransferred += transferred;
                }
                
                logger.debug("零拷贝传输完成: " + sourcePath + " -> " + destPath + ", size=" + totalTransferred);
                return totalTransferred;
            } else {
                return destChannel.transferFrom(sourceChannel, position, count);
            }
            
        } finally {
            destLock.writeLock().unlock();
            sourceLock.readLock().unlock();
        }
    }
    
    public long transferTo(Path sourcePath, long position, long count, FileChannel targetChannel) throws IOException {
        String sourceKey = sourcePath.toString();
        ReadWriteLock lock = getFileLock(sourceKey);
        
        lock.readLock().lock();
        
        try (FileChannel sourceChannel = FileChannel.open(sourcePath, StandardOpenOption.READ)) {
            return sourceChannel.transferTo(position, count, targetChannel);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public ByteBuffer mapFile(Path path, FileChannel.MapMode mode, long position, long size) throws IOException {
        String pathKey = path.toString();
        ReadWriteLock lock = getFileLock(pathKey);
        
        if (mode == FileChannel.MapMode.READ_WRITE) {
            lock.writeLock().lock();
        } else {
            lock.readLock().lock();
        }
        
        try {
            FileChannel channel = openChannel(path, mode == FileChannel.MapMode.READ_WRITE);
            return channel.map(mode, position, size);
            
        } finally {
            if (mode == FileChannel.MapMode.READ_WRITE) {
                lock.writeLock().unlock();
            } else {
                lock.readLock().unlock();
            }
        }
    }
    
    public void force(Path path, boolean metaData) throws IOException {
        String pathKey = path.toString();
        FileChannel channel = openChannels.get(pathKey);
        
        if (channel != null && channel.isOpen()) {
            channel.force(metaData);
        }
    }
    
    public long getFileSize(Path path) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            return channel.size();
        }
    }
    
    public FileLock tryLock(Path path, long position, long size, boolean shared) throws IOException {
        FileChannel channel = openChannel(path, !shared);
        return channel.tryLock(position, size, shared);
    }
    
    private ReadWriteLock getFileLock(String pathKey) {
        return fileLocks.computeIfAbsent(pathKey, k -> new ReentrantReadWriteLock());
    }
    
    public void shutdown() {
        for (String pathKey : openChannels.keySet()) {
            FileChannel channel = openChannels.get(pathKey);
            if (channel != null) {
                try {
                    channel.close();
                } catch (IOException e) {
                    logger.warn("关闭FileChannel失败: " + pathKey, e);
                }
            }
        }
        
        openChannels.clear();
        fileLocks.clear();
        
        logger.info("NIO2FileTransferEngine 已关闭");
    }
    
    public static class TransferProgress {
        private final long totalBytes;
        private final long transferredBytes;
        private final int progressPercent;
        private final long transferSpeed;
        
        public TransferProgress(long totalBytes, long transferredBytes, long transferSpeed) {
            this.totalBytes = totalBytes;
            this.transferredBytes = transferredBytes;
            this.progressPercent = totalBytes > 0 ? (int) (transferredBytes * 100 / totalBytes) : 0;
            this.transferSpeed = transferSpeed;
        }
        
        public long getTotalBytes() {
            return totalBytes;
        }
        
        public long getTransferredBytes() {
            return transferredBytes;
        }
        
        public int getProgressPercent() {
            return progressPercent;
        }
        
        public long getTransferSpeed() {
            return transferSpeed;
        }
    }
}
