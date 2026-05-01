package com.distributed.server.coordination;

import com.distributed.common.coordination.DistributedCoordinationService;
import com.distributed.common.coordination.NodeInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.PathChildrenCache;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheEvent;
import org.apache.curator.framework.recipes.leader.LeaderSelector;
import org.apache.curator.framework.recipes.leader.LeaderSelectorListener;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.zookeeper.CreateMode;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public class ZookeeperCoordinationService implements DistributedCoordinationService {
    private static final Logger logger = LogManager.getLogger(ZookeeperCoordinationService.class);
    
    private static volatile ZookeeperCoordinationService instance;
    
    private final String connectString;
    private final int sessionTimeoutMs;
    private final int connectionTimeoutMs;
    
    private CuratorFramework curatorFramework;
    private boolean connected = false;
    private boolean running = false;
    
    private NodeInfo currentNodeInfo;
    private String currentNodeId;
    
    private final Map<String, NodeInfo> nodeCache = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper = new ObjectMapper();
    
    private PathChildrenCache nodeCacheWatcher;
    private Consumer<NodeChangeEvent> nodeChangeListener;
    
    private static final String ROOT_PATH = "/distributed-fs";
    private static final String NODES_PATH = ROOT_PATH + "/nodes";
    private static final String LEADER_PATH = ROOT_PATH + "/leader";
    private static final String FILE_INDEX_PATH = ROOT_PATH + "/file-index";
    
    private ZookeeperCoordinationService(String connectString) {
        this(connectString, 30000, 10000);
    }
    
    private ZookeeperCoordinationService(String connectString, int sessionTimeoutMs, int connectionTimeoutMs) {
        this.connectString = connectString;
        this.sessionTimeoutMs = sessionTimeoutMs;
        this.connectionTimeoutMs = connectionTimeoutMs;
    }
    
    public static ZookeeperCoordinationService getInstance(String connectString) {
        if (instance == null) {
            synchronized (ZookeeperCoordinationService.class) {
                if (instance == null) {
                    instance = new ZookeeperCoordinationService(connectString);
                }
            }
        }
        return instance;
    }
    
    public static ZookeeperCoordinationService getInstance() {
        if (instance == null) {
            throw new IllegalStateException("ZookeeperCoordinationService not initialized");
        }
        return instance;
    }
    
    @Override
    public void start() throws Exception {
        if (running) {
            return;
        }
        
        logger.info("正在连接 ZooKeeper: " + connectString);
        
        curatorFramework = CuratorFrameworkFactory.builder()
            .connectString(connectString)
            .sessionTimeoutMs(sessionTimeoutMs)
            .connectionTimeoutMs(connectionTimeoutMs)
            .retryPolicy(new ExponentialBackoffRetry(1000, 3))
            .build();
        
        curatorFramework.start();
        curatorFramework.blockUntilConnected(connectionTimeoutMs, TimeUnit.MILLISECONDS);
        
        ensurePathsExist();
        startNodeCacheWatcher();
        
        connected = true;
        running = true;
        
        logger.info("ZooKeeper 连接成功");
    }
    
    private void ensurePathsExist() throws Exception {
        createPathIfNotExists(ROOT_PATH);
        createPathIfNotExists(NODES_PATH);
        createPathIfNotExists(LEADER_PATH);
        createPathIfNotExists(FILE_INDEX_PATH);
    }
    
    private void createPathIfNotExists(String path) throws Exception {
        if (curatorFramework.checkExists().forPath(path) == null) {
            curatorFramework.create()
                .creatingParentsIfNeeded()
                .forPath(path, new byte[0]);
            logger.debug("路径已创建: " + path);
        }
    }
    
    private void startNodeCacheWatcher() throws Exception {
        nodeCacheWatcher = new PathChildrenCache(curatorFramework, NODES_PATH, true);
        
        nodeCacheWatcher.getListenable().addListener((client, event) -> {
            handleNodeCacheEvent(event);
        });
        
        nodeCacheWatcher.start();
        
        refreshNodeCache();
    }
    
    private void handleNodeCacheEvent(PathChildrenCacheEvent event) {
        String path = event.getData() != null ? event.getData().getPath() : null;
        if (path == null) {
            return;
        }
        
        String nodeId = extractNodeId(path);
        if (nodeId == null) {
            return;
        }
        
        NodeInfo nodeInfo = null;
        if (event.getData() != null && event.getData().getData() != null) {
            nodeInfo = deserializeNodeInfo(event.getData().getData());
        }
        
        NodeChangeType changeType = null;
        
        switch (event.getType()) {
            case CHILD_ADDED:
                if (nodeInfo != null) {
                    nodeCache.put(nodeId, nodeInfo);
                }
                changeType = NodeChangeType.NODE_ADDED;
                logger.info("节点上线: " + nodeId);
                break;
                
            case CHILD_REMOVED:
                nodeCache.remove(nodeId);
                changeType = NodeChangeType.NODE_REMOVED;
                logger.info("节点下线: " + nodeId);
                break;
                
            case CHILD_UPDATED:
                if (nodeInfo != null) {
                    nodeCache.put(nodeId, nodeInfo);
                }
                changeType = NodeChangeType.NODE_UPDATED;
                logger.debug("节点更新: " + nodeId);
                break;
                
            default:
                break;
        }
        
        if (changeType != null && nodeChangeListener != null) {
            NodeChangeEvent changeEvent = new NodeChangeEvent(changeType, nodeId, nodeInfo);
            nodeChangeListener.accept(changeEvent);
        }
    }
    
    private String extractNodeId(String path) {
        if (!path.startsWith(NODES_PATH + "/")) {
            return null;
        }
        return path.substring(NODES_PATH.length() + 1);
    }
    
    private void refreshNodeCache() {
        try {
            List<String> children = curatorFramework.getChildren().forPath(NODES_PATH);
            for (String nodeId : children) {
                String nodePath = NODES_PATH + "/" + nodeId;
                byte[] data = curatorFramework.getData().forPath(nodePath);
                NodeInfo nodeInfo = deserializeNodeInfo(data);
                if (nodeInfo != null) {
                    nodeCache.put(nodeId, nodeInfo);
                }
            }
        } catch (Exception e) {
            logger.error("刷新节点缓存失败", e);
        }
    }
    
    @Override
    public void stop() {
        running = false;
        connected = false;
        
        if (nodeCacheWatcher != null) {
            try {
                nodeCacheWatcher.close();
            } catch (Exception e) {
                logger.warn("关闭节点缓存监听器失败", e);
            }
        }
        
        if (curatorFramework != null) {
            curatorFramework.close();
            logger.info("ZooKeeper 连接已关闭");
        }
        
        nodeCache.clear();
    }
    
    @Override
    public boolean isConnected() {
        return connected && curatorFramework != null && curatorFramework.getZookeeperClient().isConnected();
    }
    
    @Override
    public String getCurrentNodeId() {
        return currentNodeId;
    }
    
    @Override
    public NodeInfo getCurrentNodeInfo() {
        return currentNodeInfo;
    }
    
    @Override
    public void registerNode(NodeInfo nodeInfo) throws Exception {
        if (!isConnected()) {
            throw new IllegalStateException("未连接到 ZooKeeper");
        }
        
        this.currentNodeInfo = nodeInfo;
        this.currentNodeId = nodeInfo.getNodeId();
        
        String nodePath = NODES_PATH + "/" + currentNodeId;
        byte[] data = serializeNodeInfo(nodeInfo);
        
        if (curatorFramework.checkExists().forPath(nodePath) != null) {
            curatorFramework.delete().forPath(nodePath);
        }
        
        curatorFramework.create()
            .withMode(CreateMode.EPHEMERAL)
            .forPath(nodePath, data);
        
        logger.info("节点已注册: " + currentNodeId);
    }
    
    @Override
    public void unregisterNode() throws Exception {
        if (currentNodeId != null) {
            String nodePath = NODES_PATH + "/" + currentNodeId;
            if (curatorFramework.checkExists().forPath(nodePath) != null) {
                curatorFramework.delete().forPath(nodePath);
                logger.info("节点已注销: " + currentNodeId);
            }
        }
    }
    
    @Override
    public void updateNodeInfo(NodeInfo nodeInfo) throws Exception {
        if (currentNodeId == null) {
            throw new IllegalStateException("节点未注册");
        }
        
        this.currentNodeInfo = nodeInfo;
        String nodePath = NODES_PATH + "/" + currentNodeId;
        byte[] data = serializeNodeInfo(nodeInfo);
        
        curatorFramework.setData().forPath(nodePath, data);
        nodeCache.put(currentNodeId, nodeInfo);
        
        logger.trace("节点信息已更新: " + currentNodeId);
    }
    
    @Override
    public List<NodeInfo> getAllNodes() {
        return new ArrayList<>(nodeCache.values());
    }
    
    @Override
    public List<NodeInfo> getOnlineNodes() {
        List<NodeInfo> onlineNodes = new ArrayList<>();
        for (NodeInfo node : nodeCache.values()) {
            if (node.isAlive()) {
                onlineNodes.add(node);
            }
        }
        return onlineNodes;
    }
    
    @Override
    public NodeInfo getNodeInfo(String nodeId) {
        return nodeCache.get(nodeId);
    }
    
    @Override
    public void setNodeChangeListener(Consumer<NodeChangeEvent> listener) {
        this.nodeChangeListener = listener;
    }
    
    @Override
    public void sendHeartbeat() throws Exception {
        if (currentNodeInfo != null) {
            currentNodeInfo.setLastHeartbeatTime(System.currentTimeMillis());
            updateNodeInfo(currentNodeInfo);
        }
    }
    
    @Override
    public void createPath(String path, byte[] data) throws Exception {
        if (curatorFramework.checkExists().forPath(path) == null) {
            curatorFramework.create()
                .creatingParentsIfNeeded()
                .forPath(path, data);
        }
    }
    
    @Override
    public void createEphemeralPath(String path, byte[] data) throws Exception {
        curatorFramework.create()
            .creatingParentsIfNeeded()
            .withMode(CreateMode.EPHEMERAL)
            .forPath(path, data);
    }
    
    @Override
    public void setData(String path, byte[] data) throws Exception {
        if (curatorFramework.checkExists().forPath(path) == null) {
            createPath(path, data);
        } else {
            curatorFramework.setData().forPath(path, data);
        }
    }
    
    @Override
    public byte[] getData(String path) throws Exception {
        return curatorFramework.getData().forPath(path);
    }
    
    @Override
    public boolean pathExists(String path) {
        try {
            return curatorFramework.checkExists().forPath(path) != null;
        } catch (Exception e) {
            return false;
        }
    }
    
    @Override
    public void deletePath(String path) throws Exception {
        if (curatorFramework.checkExists().forPath(path) != null) {
            curatorFramework.delete().deletingChildrenIfNeeded().forPath(path);
        }
    }
    
    @Override
    public List<String> getChildren(String path) {
        try {
            return curatorFramework.getChildren().forPath(path);
        } catch (Exception e) {
            logger.error("获取子节点失败: " + path, e);
            return Collections.emptyList();
        }
    }
    
    @Override
    public DistributedLock getLock(String path) {
        return new ZookeeperDistributedLock(curatorFramework, path);
    }
    
    @Override
    public LeaderElection getLeaderElection(String electionPath, LeaderElectionListener listener) {
        return new ZookeeperLeaderElection(curatorFramework, electionPath, listener);
    }
    
    private byte[] serializeNodeInfo(NodeInfo nodeInfo) {
        try {
            return objectMapper.writeValueAsBytes(nodeInfo);
        } catch (Exception e) {
            logger.error("序列化节点信息失败", e);
            return new byte[0];
        }
    }
    
    private NodeInfo deserializeNodeInfo(byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        try {
            return objectMapper.readValue(data, NodeInfo.class);
        } catch (Exception e) {
            logger.error("反序列化节点信息失败", e);
            return null;
        }
    }
    
    private static class ZookeeperDistributedLock implements DistributedLock {
        private final InterProcessMutex mutex;
        private volatile boolean acquired = false;
        
        public ZookeeperDistributedLock(CuratorFramework client, String path) {
            this.mutex = new InterProcessMutex(client, path);
        }
        
        @Override
        public void acquire() throws Exception {
            mutex.acquire();
            acquired = true;
        }
        
        @Override
        public boolean acquire(long time, TimeUnit unit) throws Exception {
            acquired = mutex.acquire(time, unit);
            return acquired;
        }
        
        @Override
        public void release() throws Exception {
            mutex.release();
            acquired = false;
        }
        
        @Override
        public boolean isAcquired() {
            return acquired;
        }
    }
    
    private static class ZookeeperLeaderElection implements LeaderElection {
        private final LeaderSelector leaderSelector;
        private volatile boolean leader = false;
        private volatile String currentLeaderId;
        private final LeaderElectionListener listener;
        
        public ZookeeperLeaderElection(CuratorFramework client, String path, LeaderElectionListener listener) {
            this.listener = listener;
            
            this.leaderSelector = new LeaderSelector(client, path, new LeaderSelectorListener() {
                @Override
                public void takeLeadership(org.apache.curator.framework.CuratorFramework client) throws Exception {
                    leader = true;
                    if (listener != null) {
                        listener.onLeadershipGained();
                    }
                    
                    while (!Thread.currentThread().isInterrupted()) {
                        Thread.sleep(1000);
                    }
                    
                    leader = false;
                    if (listener != null) {
                        listener.onLeadershipLost();
                    }
                }
                
                @Override
                public void stateChanged(org.apache.curator.framework.CuratorFramework client, 
                                          org.apache.curator.framework.state.ConnectionState newState) {
                    if (newState == org.apache.curator.framework.state.ConnectionState.LOST) {
                        leader = false;
                        if (listener != null) {
                            listener.onLeadershipLost();
                        }
                    }
                }
            });
            
            leaderSelector.autoRequeue();
        }
        
        @Override
        public void start() throws Exception {
            leaderSelector.start();
        }
        
        @Override
        public void stop() {
            leaderSelector.close();
        }
        
        @Override
        public boolean isLeader() {
            return leader;
        }
        
        @Override
        public String getLeaderId() {
            return currentLeaderId;
        }
        
        @Override
        public List<String> getParticipants() {
            List<String> participants = new ArrayList<>();
            try {
                var ps = leaderSelector.getParticipants();
                if (ps != null) {
                    for (var p : ps) {
                        participants.add(p.getId());
                    }
                }
            } catch (Exception e) {
                logger.warn("获取参与者列表失败", e);
            }
            return participants;
        }
    }
}
