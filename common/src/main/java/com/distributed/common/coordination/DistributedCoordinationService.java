package com.distributed.common.coordination;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public interface DistributedCoordinationService {
    
    void start() throws Exception;
    
    void stop();
    
    boolean isConnected();
    
    String getCurrentNodeId();
    
    NodeInfo getCurrentNodeInfo();
    
    void registerNode(NodeInfo nodeInfo) throws Exception;
    
    void unregisterNode() throws Exception;
    
    void updateNodeInfo(NodeInfo nodeInfo) throws Exception;
    
    List<NodeInfo> getAllNodes();
    
    List<NodeInfo> getOnlineNodes();
    
    NodeInfo getNodeInfo(String nodeId);
    
    void setNodeChangeListener(Consumer<NodeChangeEvent> listener);
    
    void sendHeartbeat() throws Exception;
    
    void createPath(String path, byte[] data) throws Exception;
    
    void createEphemeralPath(String path, byte[] data) throws Exception;
    
    void setData(String path, byte[] data) throws Exception;
    
    byte[] getData(String path) throws Exception;
    
    boolean pathExists(String path);
    
    void deletePath(String path) throws Exception;
    
    List<String> getChildren(String path);
    
    DistributedLock getLock(String path);
    
    LeaderElection getLeaderElection(String electionPath, LeaderElectionListener listener);
    
    interface DistributedLock {
        void acquire() throws Exception;
        boolean acquire(long time, TimeUnit unit) throws Exception;
        void release() throws Exception;
        boolean isAcquired();
    }
    
    interface LeaderElection {
        void start() throws Exception;
        void stop();
        boolean isLeader();
        String getLeaderId();
        List<String> getParticipants();
    }
    
    interface LeaderElectionListener {
        void onLeadershipGained();
        void onLeadershipLost();
    }
    
    enum NodeChangeType {
        NODE_ADDED,
        NODE_REMOVED,
        NODE_UPDATED
    }
    
    class NodeChangeEvent {
        private final NodeChangeType type;
        private final String nodeId;
        private final NodeInfo nodeInfo;
        
        public NodeChangeEvent(NodeChangeType type, String nodeId, NodeInfo nodeInfo) {
            this.type = type;
            this.nodeId = nodeId;
            this.nodeInfo = nodeInfo;
        }
        
        public NodeChangeType getType() {
            return type;
        }
        
        public String getNodeId() {
            return nodeId;
        }
        
        public NodeInfo getNodeInfo() {
            return nodeInfo;
        }
    }
}
