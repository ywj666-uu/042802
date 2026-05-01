package com.distributed.common.coordination;

import java.io.Serializable;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class NodeInfo implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String nodeId;
    private String nodeName;
    private String host;
    private int port;
    private int transferPort;
    
    private long totalMemory;
    private long usedMemory;
    private long totalStorage;
    private long usedStorage;
    
    private NodeStatus status;
    private NodeRole role;
    
    private long lastHeartbeatTime;
    private long startupTime;
    
    private Map<String, String> metadata = new ConcurrentHashMap<>();
    
    private int sessionTimeout;
    
    public enum NodeStatus {
        ONLINE,
        OFFLINE,
        BUSY,
        MAINTENANCE,
        UNAVAILABLE
    }
    
    public enum NodeRole {
        MASTER,
        SLAVE,
        STANDALONE,
        GATEWAY
    }
    
    public NodeInfo() {
        this.startupTime = System.currentTimeMillis();
        this.status = NodeStatus.ONLINE;
        this.role = NodeRole.STANDALONE;
    }
    
    public NodeInfo(String nodeId, String host, int port) {
        this();
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
    }
    
    public String getNodeId() {
        return nodeId;
    }
    
    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }
    
    public String getNodeName() {
        return nodeName;
    }
    
    public void setNodeName(String nodeName) {
        this.nodeName = nodeName;
    }
    
    public String getHost() {
        return host;
    }
    
    public void setHost(String host) {
        this.host = host;
    }
    
    public int getPort() {
        return port;
    }
    
    public void setPort(int port) {
        this.port = port;
    }
    
    public int getTransferPort() {
        return transferPort;
    }
    
    public void setTransferPort(int transferPort) {
        this.transferPort = transferPort;
    }
    
    public long getTotalMemory() {
        return totalMemory;
    }
    
    public void setTotalMemory(long totalMemory) {
        this.totalMemory = totalMemory;
    }
    
    public long getUsedMemory() {
        return usedMemory;
    }
    
    public void setUsedMemory(long usedMemory) {
        this.usedMemory = usedMemory;
    }
    
    public long getTotalStorage() {
        return totalStorage;
    }
    
    public void setTotalStorage(long totalStorage) {
        this.totalStorage = totalStorage;
    }
    
    public long getUsedStorage() {
        return usedStorage;
    }
    
    public void setUsedStorage(long usedStorage) {
        this.usedStorage = usedStorage;
    }
    
    public NodeStatus getStatus() {
        return status;
    }
    
    public void setStatus(NodeStatus status) {
        this.status = status;
    }
    
    public NodeRole getRole() {
        return role;
    }
    
    public void setRole(NodeRole role) {
        this.role = role;
    }
    
    public long getLastHeartbeatTime() {
        return lastHeartbeatTime;
    }
    
    public void setLastHeartbeatTime(long lastHeartbeatTime) {
        this.lastHeartbeatTime = lastHeartbeatTime;
    }
    
    public long getStartupTime() {
        return startupTime;
    }
    
    public Map<String, String> getMetadata() {
        return metadata;
    }
    
    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata;
    }
    
    public void addMetadata(String key, String value) {
        this.metadata.put(key, value);
    }
    
    public int getSessionTimeout() {
        return sessionTimeout;
    }
    
    public void setSessionTimeout(int sessionTimeout) {
        this.sessionTimeout = sessionTimeout;
    }
    
    public boolean isAlive() {
        return status == NodeStatus.ONLINE || status == NodeStatus.BUSY;
    }
    
    public double getCpuUsagePercent() {
        String cpuUsage = metadata.get("cpuUsage");
        if (cpuUsage != null) {
            try {
                return Double.parseDouble(cpuUsage);
            } catch (NumberFormatException e) {
                return 0.0;
            }
        }
        return 0.0;
    }
    
    public double getMemoryUsagePercent() {
        if (totalMemory > 0) {
            return (double) usedMemory / totalMemory * 100.0;
        }
        return 0.0;
    }
    
    public double getStorageUsagePercent() {
        if (totalStorage > 0) {
            return (double) usedStorage / totalStorage * 100.0;
        }
        return 0.0;
    }
    
    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("\"nodeId\":\"").append(nodeId).append("\",");
        sb.append("\"nodeName\":\"").append(nodeName != null ? nodeName : "").append("\",");
        sb.append("\"host\":\"").append(host).append("\",");
        sb.append("\"port\":").append(port).append(",");
        sb.append("\"transferPort\":").append(transferPort).append(",");
        sb.append("\"status\":\"").append(status.name()).append("\",");
        sb.append("\"role\":\"").append(role.name()).append("\"");
        sb.append("}");
        return sb.toString();
    }
    
    @Override
    public String toString() {
        return "NodeInfo{" +
            "nodeId='" + nodeId + '\'' +
            ", host='" + host + '\'' +
            ", port=" + port +
            ", status=" + status +
            ", role=" + role +
            '}';
    }
}
