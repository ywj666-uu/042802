package com.distributed.common.transfer;

import io.netty.channel.Channel;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class HeartbeatManager {
    private static final Logger logger = LogManager.getLogger(HeartbeatManager.class);
    
    private static volatile HeartbeatManager instance;
    
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final Map<String, HeartbeatSession> sessions = new ConcurrentHashMap<>();
    
    private int heartbeatIntervalMs = 3000;
    private int heartbeatTimeoutMs = 10000;
    private int maxMissedHeartbeats = 3;
    
    private final AtomicLong totalHeartbeatsSent = new AtomicLong(0);
    private final AtomicLong totalHeartbeatsReceived = new AtomicLong(0);
    private final AtomicLong totalTimeouts = new AtomicLong(0);
    
    private HeartbeatListener listener;
    private FileBlockTransferAdapter transferAdapter;

    private HeartbeatManager() {
    }

    public static HeartbeatManager getInstance() {
        if (instance == null) {
            synchronized (HeartbeatManager.class) {
                if (instance == null) {
                    instance = new HeartbeatManager();
                }
            }
        }
        return instance;
    }

    public void setTransferAdapter(FileBlockTransferAdapter transferAdapter) {
        this.transferAdapter = transferAdapter;
    }

    public void setHeartbeatListener(HeartbeatListener listener) {
        this.listener = listener;
    }

    public void registerSession(String sessionId, Channel channel, TransferTask task) {
        if (sessionId == null || channel == null) {
            return;
        }
        
        HeartbeatSession session = new HeartbeatSession(sessionId, channel, task);
        sessions.put(sessionId, session);
        
        scheduleHeartbeat(session);
        
        logger.debug("心跳会话已注册: " + sessionId);
    }

    public void unregisterSession(String sessionId) {
        if (sessionId == null) {
            return;
        }
        
        HeartbeatSession session = sessions.remove(sessionId);
        if (session != null) {
            if (session.scheduledFuture != null) {
                session.scheduledFuture.cancel(false);
            }
            logger.debug("心跳会话已注销: " + sessionId);
        }
    }

    public void onHeartbeatReceived(String sessionId) {
        HeartbeatSession session = sessions.get(sessionId);
        if (session == null) {
            return;
        }
        
        session.lastHeartbeatTime = System.currentTimeMillis();
        session.missedCount = 0;
        totalHeartbeatsReceived.incrementAndGet();
        
        if (listener != null) {
            listener.onHeartbeatReceived(sessionId);
        }
        
        logger.trace("收到心跳: sessionId=" + sessionId);
    }

    public void onHeartbeatSent(String sessionId) {
        totalHeartbeatsSent.incrementAndGet();
        
        if (listener != null) {
            listener.onHeartbeatSent(sessionId);
        }
    }

    private void scheduleHeartbeat(HeartbeatSession session) {
        session.scheduledFuture = scheduler.scheduleAtFixedRate(
            () -> checkAndSendHeartbeat(session),
            heartbeatIntervalMs,
            heartbeatIntervalMs,
            TimeUnit.MILLISECONDS
        );
    }

    private void checkAndSendHeartbeat(HeartbeatSession session) {
        if (session.channel == null || !session.channel.isActive()) {
            handleTimeout(session);
            return;
        }
        
        long now = System.currentTimeMillis();
        long timeSinceLastHeartbeat = now - session.lastHeartbeatTime;
        
        if (timeSinceLastHeartbeat > heartbeatTimeoutMs) {
            session.missedCount++;
            
            if (session.missedCount >= maxMissedHeartbeats) {
                handleTimeout(session);
                return;
            }
        }
        
        if (transferAdapter != null) {
            try {
                transferAdapter.sendHeartbeat(session.channel, session.sessionId);
                onHeartbeatSent(session.sessionId);
            } catch (Exception e) {
                logger.warn("发送心跳失败: sessionId=" + session.sessionId, e);
            }
        }
    }

    private void handleTimeout(HeartbeatSession session) {
        totalTimeouts.incrementAndGet();
        unregisterSession(session.sessionId);
        
        if (session.task != null) {
            session.task.setStatus(TransferTask.TransferStatus.TIMEOUT);
        }
        
        if (listener != null) {
            listener.onHeartbeatTimeout(session.sessionId, session.task);
        }
        
        logger.warn("心跳超时: sessionId=" + session.sessionId + 
            ", missedCount=" + session.missedCount);
    }

    public void updateHeartbeat(String sessionId) {
        HeartbeatSession session = sessions.get(sessionId);
        if (session != null) {
            session.lastHeartbeatTime = System.currentTimeMillis();
            session.missedCount = 0;
        }
    }

    public boolean isSessionAlive(String sessionId) {
        HeartbeatSession session = sessions.get(sessionId);
        if (session == null) {
            return false;
        }
        
        long timeSinceLastHeartbeat = System.currentTimeMillis() - session.lastHeartbeatTime;
        return timeSinceLastHeartbeat < heartbeatTimeoutMs;
    }

    public long getTimeSinceLastHeartbeat(String sessionId) {
        HeartbeatSession session = sessions.get(sessionId);
        if (session == null) {
            return -1;
        }
        return System.currentTimeMillis() - session.lastHeartbeatTime;
    }

    public int getActiveSessionCount() {
        return sessions.size();
    }

    public void sendManualHeartbeat(String sessionId) {
        HeartbeatSession session = sessions.get(sessionId);
        if (session == null || session.channel == null) {
            return;
        }
        
        if (transferAdapter != null && session.channel.isActive()) {
            try {
                transferAdapter.sendHeartbeat(session.channel, sessionId);
                onHeartbeatSent(sessionId);
                logger.debug("手动心跳已发送: sessionId=" + sessionId);
            } catch (Exception e) {
                logger.warn("发送手动心跳失败: sessionId=" + sessionId, e);
            }
        }
    }

    public void shutdown() {
        for (HeartbeatSession session : sessions.values()) {
            if (session.scheduledFuture != null) {
                session.scheduledFuture.cancel(false);
            }
        }
        sessions.clear();
        
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
        
        logger.info("HeartbeatManager 已关闭，活跃会话数: " + getActiveSessionCount());
    }

    public long getTotalHeartbeatsSent() {
        return totalHeartbeatsSent.get();
    }

    public long getTotalHeartbeatsReceived() {
        return totalHeartbeatsReceived.get();
    }

    public long getTotalTimeouts() {
        return totalTimeouts.get();
    }

    public int getHeartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    public void setHeartbeatIntervalMs(int heartbeatIntervalMs) {
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public int getHeartbeatTimeoutMs() {
        return heartbeatTimeoutMs;
    }

    public void setHeartbeatTimeoutMs(int heartbeatTimeoutMs) {
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
    }

    public int getMaxMissedHeartbeats() {
        return maxMissedHeartbeats;
    }

    public void setMaxMissedHeartbeats(int maxMissedHeartbeats) {
        this.maxMissedHeartbeats = maxMissedHeartbeats;
    }

    @FunctionalInterface
    public interface HeartbeatListener {
        void onHeartbeatReceived(String sessionId);
        
        default void onHeartbeatSent(String sessionId) {
        }
        
        default void onHeartbeatTimeout(String sessionId, TransferTask task) {
        }
    }

    private static class HeartbeatSession {
        final String sessionId;
        final Channel channel;
        final TransferTask task;
        volatile long lastHeartbeatTime;
        volatile int missedCount;
        ScheduledFuture<?> scheduledFuture;

        HeartbeatSession(String sessionId, Channel channel, TransferTask task) {
            this.sessionId = sessionId;
            this.channel = channel;
            this.task = task;
            this.lastHeartbeatTime = System.currentTimeMillis();
            this.missedCount = 0;
        }
    }
}
