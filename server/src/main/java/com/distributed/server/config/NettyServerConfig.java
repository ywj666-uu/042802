package com.distributed.server.config;

public class NettyServerConfig {
    private int tcpPort = 8888;
    private int udpPort = 8889;
    private int bossThreads = 1;
    private int workerThreads = Runtime.getRuntime().availableProcessors() * 2;
    private int udpThreads = Runtime.getRuntime().availableProcessors();
    private String dataDirectory = "./data";
    private String fileStorageDirectory = "./data/files";
    private long defaultDiskQuota = 10L * 1024 * 1024 * 1024;
    private int maxConcurrentTransfers = 100;
    private int blockSize = 65536;
    private int windowSize = 64;
    private int udpTimeout = 5000;
    private int maxRetries = 3;
    private String adminUsername = "admin";
    private String adminPassword = "admin123";

    public int getTcpPort() {
        return tcpPort;
    }

    public void setTcpPort(int tcpPort) {
        this.tcpPort = tcpPort;
    }

    public int getUdpPort() {
        return udpPort;
    }

    public void setUdpPort(int udpPort) {
        this.udpPort = udpPort;
    }

    public int getBossThreads() {
        return bossThreads;
    }

    public void setBossThreads(int bossThreads) {
        this.bossThreads = bossThreads;
    }

    public int getWorkerThreads() {
        return workerThreads;
    }

    public void setWorkerThreads(int workerThreads) {
        this.workerThreads = workerThreads;
    }

    public int getUdpThreads() {
        return udpThreads;
    }

    public void setUdpThreads(int udpThreads) {
        this.udpThreads = udpThreads;
    }

    public String getDataDirectory() {
        return dataDirectory;
    }

    public void setDataDirectory(String dataDirectory) {
        this.dataDirectory = dataDirectory;
    }

    public String getFileStorageDirectory() {
        return fileStorageDirectory;
    }

    public void setFileStorageDirectory(String fileStorageDirectory) {
        this.fileStorageDirectory = fileStorageDirectory;
    }

    public long getDefaultDiskQuota() {
        return defaultDiskQuota;
    }

    public void setDefaultDiskQuota(long defaultDiskQuota) {
        this.defaultDiskQuota = defaultDiskQuota;
    }

    public int getMaxConcurrentTransfers() {
        return maxConcurrentTransfers;
    }

    public void setMaxConcurrentTransfers(int maxConcurrentTransfers) {
        this.maxConcurrentTransfers = maxConcurrentTransfers;
    }

    public int getBlockSize() {
        return blockSize;
    }

    public void setBlockSize(int blockSize) {
        this.blockSize = blockSize;
    }

    public int getWindowSize() {
        return windowSize;
    }

    public void setWindowSize(int windowSize) {
        this.windowSize = windowSize;
    }

    public int getUdpTimeout() {
        return udpTimeout;
    }

    public void setUdpTimeout(int udpTimeout) {
        this.udpTimeout = udpTimeout;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public String getAdminUsername() {
        return adminUsername;
    }

    public void setAdminUsername(String adminUsername) {
        this.adminUsername = adminUsername;
    }

    public String getAdminPassword() {
        return adminPassword;
    }

    public void setAdminPassword(String adminPassword) {
        this.adminPassword = adminPassword;
    }
}
