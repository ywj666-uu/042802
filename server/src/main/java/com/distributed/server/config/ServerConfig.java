package com.distributed.server.config;

public class ServerConfig {
    private int tcpPort = 8888;
    private int udpPort = 8889;
    private String dataDirectory = "./data";
    private String fileStorageDirectory = "./data/files";
    private String userDataDirectory = "./data/users";
    private String logDirectory = "./data/logs";
    private long defaultDiskQuota = 10 * 1024 * 1024 * 1024;
    private int maxConcurrentUsers = 100;
    private int bufferSize = 8192;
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

    public String getUserDataDirectory() {
        return userDataDirectory;
    }

    public void setUserDataDirectory(String userDataDirectory) {
        this.userDataDirectory = userDataDirectory;
    }

    public String getLogDirectory() {
        return logDirectory;
    }

    public void setLogDirectory(String logDirectory) {
        this.logDirectory = logDirectory;
    }

    public long getDefaultDiskQuota() {
        return defaultDiskQuota;
    }

    public void setDefaultDiskQuota(long defaultDiskQuota) {
        this.defaultDiskQuota = defaultDiskQuota;
    }

    public int getMaxConcurrentUsers() {
        return maxConcurrentUsers;
    }

    public void setMaxConcurrentUsers(int maxConcurrentUsers) {
        this.maxConcurrentUsers = maxConcurrentUsers;
    }

    public int getBufferSize() {
        return bufferSize;
    }

    public void setBufferSize(int bufferSize) {
        this.bufferSize = bufferSize;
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
