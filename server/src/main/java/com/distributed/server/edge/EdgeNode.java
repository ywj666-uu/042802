package com.distributed.server.edge;

import java.io.Serializable;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class EdgeNode implements Serializable {
    private static final long serialVersionUID = 1L;
    
    public static final String NODE_TYPE_INDUSTRIAL = "industrial";
    public static final String NODE_TYPE_DESKTOP = "desktop";
    public static final String NODE_TYPE_NAS = "nas";
    public static final String NODE_TYPE_GATEWAY = "gateway";
    public static final String NODE_TYPE_CAMERA = "camera";
    public static final String NODE_TYPE_SENSOR = "sensor";
    
    private final String nodeId;
    private final String nodeType;
    private String nodeName;
    private String description;
    
    private String host;
    private int port;
    private int grpcPort;
    private int httpPort;
    
    private volatile NodeStatus status;
    private volatile long lastHeartbeat;
    private volatile long registerTime;
    
    private long totalMemory;
    private volatile long availableMemory;
    private int cpuCores;
    private volatile double cpuUsage;
    
    private long totalStorage;
    private volatile long availableStorage;
    
    private final Set<String> supportedProtocols = ConcurrentHashMap.newKeySet();
    private final Map<String, String> deviceTags = new ConcurrentHashMap<>();
    private final Map<String, Object> metadata = new ConcurrentHashMap<>();
    
    private volatile int priority;
    private volatile boolean enabled;
    
    private String location;
    private String factoryId;
    private String productionLine;
    
    private volatile double score;
    
    public EdgeNode(String nodeId, String nodeType) {
        this.nodeId = nodeId;
        this.nodeType = nodeType;
        this.status = NodeStatus.OFFLINE;
        this.registerTime = System.currentTimeMillis();
        this.lastHeartbeat = this.registerTime;
        this.enabled = true;
        this.priority = 50;
        this.score = 0.0;
    }

    public String getNodeId() {
        return nodeId;
    }

    public String getNodeType() {
        return nodeType;
    }

    public String getNodeName() {
        return nodeName;
    }

    public void setNodeName(String nodeName) {
        this.nodeName = nodeName;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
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

    public int getGrpcPort() {
        return grpcPort;
    }

    public void setGrpcPort(int grpcPort) {
        this.grpcPort = grpcPort;
    }

    public int getHttpPort() {
        return httpPort;
    }

    public void setHttpPort(int httpPort) {
        this.httpPort = httpPort;
    }

    public NodeStatus getStatus() {
        return status;
    }

    public void setStatus(NodeStatus status) {
        this.status = status;
    }

    public long getLastHeartbeat() {
        return lastHeartbeat;
    }

    public void setLastHeartbeat(long lastHeartbeat) {
        this.lastHeartbeat = lastHeartbeat;
    }

    public long getRegisterTime() {
        return registerTime;
    }

    public long getTotalMemory() {
        return totalMemory;
    }

    public void setTotalMemory(long totalMemory) {
        this.totalMemory = totalMemory;
    }

    public long getAvailableMemory() {
        return availableMemory;
    }

    public void setAvailableMemory(long availableMemory) {
        this.availableMemory = availableMemory;
    }

    public int getCpuCores() {
        return cpuCores;
    }

    public void setCpuCores(int cpuCores) {
        this.cpuCores = cpuCores;
    }

    public double getCpuUsage() {
        return cpuUsage;
    }

    public void setCpuUsage(double cpuUsage) {
        this.cpuUsage = cpuUsage;
    }

    public long getTotalStorage() {
        return totalStorage;
    }

    public void setTotalStorage(long totalStorage) {
        this.totalStorage = totalStorage;
    }

    public long getAvailableStorage() {
        return availableStorage;
    }

    public void setAvailableStorage(long availableStorage) {
        this.availableStorage = availableStorage;
    }

    public Set<String> getSupportedProtocols() {
        return supportedProtocols;
    }

    public void addSupportedProtocol(String protocol) {
        supportedProtocols.add(protocol);
    }

    public Map<String, String> getDeviceTags() {
        return deviceTags;
    }

    public void setDeviceTag(String key, String value) {
        deviceTags.put(key, value);
    }

    public String getDeviceTag(String key) {
        return deviceTags.get(key);
    }

    public Map<String, Object> getMetadata() {
        return metadata;
    }

    public void setMetadata(String key, Object value) {
        metadata.put(key, value);
    }

    public Object getMetadata(String key) {
        return metadata.get(key);
    }

    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getLocation() {
        return location;
    }

    public void setLocation(String location) {
        this.location = location;
    }

    public String getFactoryId() {
        return factoryId;
    }

    public void setFactoryId(String factoryId) {
        this.factoryId = factoryId;
    }

    public String getProductionLine() {
        return productionLine;
    }

    public void setProductionLine(String productionLine) {
        this.productionLine = productionLine;
    }

    public double getScore() {
        return score;
    }

    public void setScore(double score) {
        this.score = score;
    }

    public boolean isOnline() {
        return status == NodeStatus.ONLINE;
    }

    public boolean isAvailable() {
        return isOnline() && enabled && cpuUsage < 80 && availableMemory > totalMemory * 0.1;
    }

    public long getUpTime() {
        return System.currentTimeMillis() - registerTime;
    }

    public double getMemoryUsagePercent() {
        if (totalMemory <= 0) return 0;
        return ((double) (totalMemory - availableMemory) / totalMemory) * 100;
    }

    public double getStorageUsagePercent() {
        if (totalStorage <= 0) return 0;
        return ((double) (totalStorage - availableStorage) / totalStorage) * 100;
    }

    public static class Builder {
        private final String nodeId;
        private final String nodeType;
        private String nodeName;
        private String host;
        private int port;
        private String location;
        private String factoryId;
        
        public Builder(String nodeId, String nodeType) {
            this.nodeId = nodeId;
            this.nodeType = nodeType;
        }
        
        public Builder nodeName(String nodeName) {
            this.nodeName = nodeName;
            return this;
        }
        
        public Builder host(String host) {
            this.host = host;
            return this;
        }
        
        public Builder port(int port) {
            this.port = port;
            return this;
        }
        
        public Builder location(String location) {
            this.location = location;
            return this;
        }
        
        public Builder factoryId(String factoryId) {
            this.factoryId = factoryId;
            return this;
        }
        
        public EdgeNode build() {
            EdgeNode node = new EdgeNode(nodeId, nodeType);
            if (nodeName != null) node.setNodeName(nodeName);
            if (host != null) node.setHost(host);
            if (port > 0) node.setPort(port);
            if (location != null) node.setLocation(location);
            if (factoryId != null) node.setFactoryId(factoryId);
            return node;
        }
    }
}

enum NodeStatus {
    ONLINE("在线"),
    OFFLINE("离线"),
    BUSY("繁忙"),
    MAINTENANCE("维护中"),
    ERROR("错误");
    
    private final String description;
    
    NodeStatus(String description) {
        this.description = description;
    }
    
    public String getDescription() {
        return description;
    }
}
