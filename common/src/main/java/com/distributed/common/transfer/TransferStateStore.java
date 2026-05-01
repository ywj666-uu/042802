package com.distributed.common.transfer;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class TransferStateStore {
    private static final Logger logger = LogManager.getLogger(TransferStateStore.class);
    
    private static volatile TransferStateStore instance;
    
    private final Map<String, TransferTask> inMemoryStore = new ConcurrentHashMap<>();
    private final Map<String, Long> lastPersistTime = new ConcurrentHashMap<>();
    
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    
    private String persistenceDirectory = "./transfer_states";
    private int autoPersistIntervalSeconds = 30;
    private boolean enablePersistence = true;
    
    private final AtomicLong totalPersistCount = new AtomicLong(0);
    private final AtomicLong totalLoadCount = new AtomicLong(0);

    private TransferStateStore() {
        initialize();
    }

    public static TransferStateStore getInstance() {
        if (instance == null) {
            synchronized (TransferStateStore.class) {
                if (instance == null) {
                    instance = new TransferStateStore();
                }
            }
        }
        return instance;
    }

    private void initialize() {
        if (enablePersistence) {
            try {
                Path path = Paths.get(persistenceDirectory);
                if (!Files.exists(path)) {
                    Files.createDirectories(path);
                    logger.info("传输状态持久化目录已创建: " + persistenceDirectory);
                }
                
                loadAllFromDisk();
                
                scheduler.scheduleAtFixedRate(
                    this::persistAll, 
                    autoPersistIntervalSeconds, 
                    autoPersistIntervalSeconds, 
                    TimeUnit.SECONDS
                );
                
            } catch (Exception e) {
                logger.error("初始化传输状态存储器失败", e);
            }
        }
    }

    public void save(String transferId, TransferTask task) {
        if (transferId == null || task == null) {
            return;
        }
        
        lock.writeLock().lock();
        try {
            inMemoryStore.put(transferId, task);
            if (enablePersistence) {
                persist(transferId, task);
            }
        } finally {
            lock.writeLock().unlock();
        }
        
        logger.debug("传输任务已保存: " + transferId);
    }

    public TransferTask get(String transferId) {
        if (transferId == null) {
            return null;
        }
        
        lock.readLock().lock();
        try {
            TransferTask task = inMemoryStore.get(transferId);
            if (task == null && enablePersistence) {
                task = loadFromDisk(transferId);
                if (task != null) {
                    inMemoryStore.put(transferId, task);
                }
            }
            return task;
        } finally {
            lock.readLock().unlock();
        }
    }

    public TransferTask remove(String transferId) {
        if (transferId == null) {
            return null;
        }
        
        lock.writeLock().lock();
        try {
            TransferTask task = inMemoryStore.remove(transferId);
            lastPersistTime.remove(transferId);
            if (enablePersistence) {
                deleteFromDisk(transferId);
            }
            return task;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public boolean exists(String transferId) {
        if (transferId == null) {
            return false;
        }
        
        lock.readLock().lock();
        try {
            if (inMemoryStore.containsKey(transferId)) {
                return true;
            }
            if (enablePersistence) {
                return fileExists(transferId);
            }
            return false;
        } finally {
            lock.readLock().unlock();
        }
    }

    public List<TransferTask> getAll() {
        lock.readLock().lock();
        try {
            List<TransferTask> tasks = new ArrayList<>(inMemoryStore.values());
            if (enablePersistence) {
                List<TransferTask> diskTasks = loadAllFromDisk();
                for (TransferTask task : diskTasks) {
                    if (!inMemoryStore.containsKey(task.getTransferId())) {
                        tasks.add(task);
                        inMemoryStore.put(task.getTransferId(), task);
                    }
                }
            }
            return tasks;
        } finally {
            lock.readLock().unlock();
        }
    }

    public List<TransferTask> getActiveTransfers() {
        List<TransferTask> all = getAll();
        List<TransferTask> active = new ArrayList<>();
        for (TransferTask task : all) {
            if (task.getStatus() == TransferTask.TransferStatus.TRANSFERRING ||
                task.getStatus() == TransferTask.TransferStatus.PAUSED ||
                task.getStatus() == TransferTask.TransferStatus.PENDING) {
                active.add(task);
            }
        }
        return active;
    }

    public List<TransferTask> getIncompleteTransfers() {
        List<TransferTask> all = getAll();
        List<TransferTask> incomplete = new ArrayList<>();
        for (TransferTask task : all) {
            if (task.getStatus() != TransferTask.TransferStatus.COMPLETED &&
                task.getStatus() != TransferTask.TransferStatus.CANCELLED &&
                task.getStatus() != TransferTask.TransferStatus.FAILED) {
                incomplete.add(task);
            }
        }
        return incomplete;
    }

    public List<TransferTask> getResumableTransfers() {
        List<TransferTask> all = getAll();
        List<TransferTask> resumable = new ArrayList<>();
        for (TransferTask task : all) {
            if (task.getStatus() == TransferTask.TransferStatus.PAUSED ||
                task.getStatus() == TransferTask.TransferStatus.TIMEOUT ||
                (task.getStatus() == TransferTask.TransferStatus.TRANSFERRING && 
                 !task.isConnectionAlive(task.getTimeoutMs() * 3))) {
                resumable.add(task);
            }
        }
        return resumable;
    }

    public void updateProgress(String transferId, long transferredSize, int progress) {
        TransferTask task = get(transferId);
        if (task != null) {
            task.setTransferredSize(transferredSize);
            save(transferId, task);
        }
    }

    public void updateStatus(String transferId, TransferTask.TransferStatus status) {
        TransferTask task = get(transferId);
        if (task != null) {
            task.setStatus(status);
            task.setLastUpdateTime(System.currentTimeMillis());
            save(transferId, task);
        }
    }

    public void markBlockReceived(String transferId, int blockNumber) {
        TransferTask task = get(transferId);
        if (task != null) {
            task.markBlockReceived(blockNumber);
            save(transferId, task);
        }
    }

    public void markBlockAcked(String transferId, int blockNumber) {
        TransferTask task = get(transferId);
        if (task != null) {
            task.markBlockAcked(blockNumber);
            save(transferId, task);
        }
    }

    public void updateHeartbeat(String transferId) {
        TransferTask task = get(transferId);
        if (task != null) {
            task.updateHeartbeat();
            save(transferId, task);
        }
    }

    private void persist(String transferId, TransferTask task) {
        if (!enablePersistence) {
            return;
        }
        
        long now = System.currentTimeMillis();
        Long lastTime = lastPersistTime.get(transferId);
        
        if (lastTime != null && (now - lastTime) < 5000) {
            return;
        }
        
        try {
            String filePath = getStateFilePath(transferId);
            try (ObjectOutputStream oos = new ObjectOutputStream(
                    new FileOutputStream(filePath))) {
                oos.writeObject(task);
            }
            lastPersistTime.put(transferId, now);
            totalPersistCount.incrementAndGet();
            
        } catch (Exception e) {
            logger.error("持久化传输状态失败: " + transferId, e);
        }
    }

    private TransferTask loadFromDisk(String transferId) {
        try {
            String filePath = getStateFilePath(transferId);
            File file = new File(filePath);
            if (!file.exists()) {
                return null;
            }
            
            try (ObjectInputStream ois = new ObjectInputStream(
                    new FileInputStream(filePath))) {
                Object obj = ois.readObject();
                if (obj instanceof TransferTask) {
                    totalLoadCount.incrementAndGet();
                    return (TransferTask) obj;
                }
            }
        } catch (Exception e) {
            logger.error("从磁盘加载传输状态失败: " + transferId, e);
        }
        return null;
    }

    private List<TransferTask> loadAllFromDisk() {
        List<TransferTask> tasks = new ArrayList<>();
        try {
            File dir = new File(persistenceDirectory);
            if (!dir.exists() || !dir.isDirectory()) {
                return tasks;
            }
            
            File[] files = dir.listFiles((d, name) -> name.endsWith(".state"));
            if (files == null) {
                return tasks;
            }
            
            for (File file : files) {
                try {
                    String transferId = file.getName().replace(".state", "");
                    TransferTask task = loadFromDisk(transferId);
                    if (task != null) {
                        tasks.add(task);
                    }
                } catch (Exception e) {
                    logger.warn("加载状态文件失败: " + file.getName(), e);
                }
            }
            
        } catch (Exception e) {
            logger.error("从磁盘加载所有传输状态失败", e);
        }
        return tasks;
    }

    private void persistAll() {
        if (!enablePersistence) {
            return;
        }
        
        for (Map.Entry<String, TransferTask> entry : inMemoryStore.entrySet()) {
            String transferId = entry.getKey();
            TransferTask task = entry.getValue();
            
            if (task.getStatus() == TransferTask.TransferStatus.TRANSFERRING ||
                task.getStatus() == TransferTask.TransferStatus.PAUSED ||
                task.getStatus() == TransferTask.TransferStatus.PENDING) {
                persist(transferId, task);
            }
        }
    }

    private void deleteFromDisk(String transferId) {
        try {
            String filePath = getStateFilePath(transferId);
            File file = new File(filePath);
            if (file.exists()) {
                if (file.delete()) {
                    logger.debug("状态文件已删除: " + filePath);
                }
            }
        } catch (Exception e) {
            logger.error("删除状态文件失败: " + transferId, e);
        }
    }

    private boolean fileExists(String transferId) {
        String filePath = getStateFilePath(transferId);
        return new File(filePath).exists();
    }

    private String getStateFilePath(String transferId) {
        return persistenceDirectory + File.separator + transferId + ".state";
    }

    public void clearCompleted(long olderThanDays) {
        long cutoffTime = System.currentTimeMillis() - (olderThanDays * 24 * 60 * 60 * 1000L);
        List<String> toRemove = new ArrayList<>();
        
        for (Map.Entry<String, TransferTask> entry : inMemoryStore.entrySet()) {
            TransferTask task = entry.getValue();
            if (task.getStatus() == TransferTask.TransferStatus.COMPLETED &&
                task.getLastUpdateTime() < cutoffTime) {
                toRemove.add(entry.getKey());
            }
        }
        
        for (String transferId : toRemove) {
            remove(transferId);
        }
        
        logger.info("已清理 " + toRemove.size() + " 个过期的已完成传输任务");
    }

    public void shutdown() {
        persistAll();
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
        logger.info("TransferStateStore 已关闭");
    }

    public long getTotalPersistCount() {
        return totalPersistCount.get();
    }

    public long getTotalLoadCount() {
        return totalLoadCount.get();
    }

    public int getInMemoryTaskCount() {
        return inMemoryStore.size();
    }

    public String getPersistenceDirectory() {
        return persistenceDirectory;
    }

    public void setPersistenceDirectory(String persistenceDirectory) {
        this.persistenceDirectory = persistenceDirectory;
    }

    public int getAutoPersistIntervalSeconds() {
        return autoPersistIntervalSeconds;
    }

    public void setAutoPersistIntervalSeconds(int autoPersistIntervalSeconds) {
        this.autoPersistIntervalSeconds = autoPersistIntervalSeconds;
    }

    public boolean isEnablePersistence() {
        return enablePersistence;
    }

    public void setEnablePersistence(boolean enablePersistence) {
        this.enablePersistence = enablePersistence;
    }
}
