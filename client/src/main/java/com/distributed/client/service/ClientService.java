package com.distributed.client.service;

import com.distributed.client.config.NettyClientConfig;
import com.distributed.client.network.NettyTcpClient;
import com.distributed.client.network.UdpTransferClient;
import com.distributed.common.model.*;
import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.NettyMessage;

import java.io.File;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class ClientService {
    private final NettyClientConfig config;
    private final NettyTcpClient tcpClient;
    private final UdpTransferClient udpClient;
    private final FileTransferManager transferManager;
    
    private User currentUser;
    private final Map<String, UdpTransferClient.TransferSession> transferSessions = new ConcurrentHashMap<>();

    public ClientService(NettyClientConfig config) {
        this.config = config;
        this.tcpClient = new NettyTcpClient(config);
        this.udpClient = new UdpTransferClient(config);
        this.transferManager = new FileTransferManager(tcpClient, udpClient, config);
    }

    public boolean connect() throws Exception {
        boolean tcpConnected = tcpClient.connect();
        if (tcpConnected) {
            udpClient.start(config.getServerHost(), config.getServerUdpPort());
        }
        return tcpConnected;
    }

    public void disconnect() {
        if (currentUser != null) {
            try {
                logout();
            } catch (Exception e) {
            }
        }
        
        for (UdpTransferClient.TransferSession session : transferSessions.values()) {
            if (session.getStatus() == TransferStatus.TRANSFERRING || 
                session.getStatus() == TransferStatus.PAUSED) {
                udpClient.cancelSession(session.getSessionId());
            }
        }
        transferSessions.clear();
        
        udpClient.stop();
        tcpClient.disconnect();
    }

    public User login(String username, String password) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("username", username);
        headers.put("password", password);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.LOGIN_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            currentUser = (User) response.getBody();
            return currentUser;
        } else {
            throw new Exception(response.getErrorMessage() != null ? 
                response.getErrorMessage() : "登录失败");
        }
    }

    public void logout() throws Exception {
        if (currentUser != null) {
            NettyMessage response = tcpClient.sendMessage(MessageType.LOGOUT_REQUEST, null, null);
            currentUser = null;
            if (!response.isSuccess()) {
                throw new Exception(response.getErrorMessage());
            }
        }
    }

    public User getCurrentUser() {
        return currentUser;
    }

    public boolean isLoggedIn() {
        return currentUser != null;
    }

    public boolean isConnected() {
        return tcpClient.isConnected();
    }

    @SuppressWarnings("unchecked")
    public List<FileMetadata> getFileList() throws Exception {
        NettyMessage response = tcpClient.sendMessage(MessageType.FILE_LIST_REQUEST, null, null);
        
        if (response.isSuccess()) {
            return (List<FileMetadata>) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    @SuppressWarnings("unchecked")
    public List<FileMetadata> searchFiles(String keyword) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("keyword", keyword);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.FILE_SEARCH_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            return (List<FileMetadata>) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    @SuppressWarnings("unchecked")
    public List<FileMetadata> searchFilesByCategory(FileCategory category) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("category", category.name());
        
        NettyMessage response = tcpClient.sendMessage(MessageType.FILE_SEARCH_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            return (List<FileMetadata>) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public String uploadFile(File file) throws Exception {
        return transferManager.uploadFile(file);
    }

    public String downloadFile(FileMetadata metadata) throws Exception {
        return transferManager.downloadFile(metadata);
    }

    public String downloadFile(FileMetadata metadata, File targetFile) throws Exception {
        return transferManager.downloadFile(metadata, targetFile);
    }

    public void deleteFile(String fileId) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("fileId", fileId);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.FILE_DELETE_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void renameFile(String fileId, String newName) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("fileId", fileId);
        headers.put("newName", newName);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.FILE_RENAME_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public FileMetadata getFileMetadata(String fileId) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("fileId", fileId);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.GET_FILE_METADATA_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            return (FileMetadata) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public ShareLink createShareLink(String fileId, int maxDownloads) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("fileId", fileId);
        headers.put("maxDownloads", maxDownloads);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.CREATE_SHARE_LINK_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            return (ShareLink) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void deleteShareLink(String linkId) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("linkId", linkId);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.DELETE_SHARE_LINK_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public FileMetadata getFileByShareCode(String shareCode) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("shareCode", shareCode);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.GET_SHARE_FILE_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            return (FileMetadata) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public DiskQuota getDiskQuota() throws Exception {
        return getDiskQuota(currentUser.getUserId());
    }

    @SuppressWarnings("unchecked")
    public DiskQuota getDiskQuota(String userId) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("userId", userId);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.GET_DISK_QUOTA_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            Map<String, Object> data = (Map<String, Object>) response.getBody();
            return (DiskQuota) data.get("quota");
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public long getUsedSpace() throws Exception {
        return getUsedSpace(currentUser.getUserId());
    }

    @SuppressWarnings("unchecked")
    public long getUsedSpace(String userId) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("userId", userId);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.GET_DISK_QUOTA_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            Map<String, Object> data = (Map<String, Object>) response.getBody();
            return (Long) data.get("usedSpace");
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    @SuppressWarnings("unchecked")
    public List<OperationLog> getOperationLogs() throws Exception {
        return getOperationLogs(null, null, null);
    }

    @SuppressWarnings("unchecked")
    public List<OperationLog> getOperationLogs(String userId, String operationType, Boolean success) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        if (userId != null) headers.put("userId", userId);
        if (operationType != null) headers.put("operationType", operationType);
        if (success != null) headers.put("success", success);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.GET_OPERATION_LOGS_REQUEST, headers, null);
        
        if (response.isSuccess()) {
            return (List<OperationLog>) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    @SuppressWarnings("unchecked")
    public List<User> getUserList() throws Exception {
        NettyMessage response = tcpClient.sendMessage(MessageType.GET_USER_LIST_REQUEST, null, null);
        
        if (response.isSuccess()) {
            return (List<User>) response.getBody();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void createUser(String username, String password, UserRole role) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("username", username);
        headers.put("password", password);
        headers.put("role", role.name());
        
        NettyMessage response = tcpClient.sendMessage(MessageType.CREATE_USER_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void deleteUser(String userId) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("userId", userId);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.DELETE_USER_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void setFilePermission(String fileId, String targetUserId, PermissionType type) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("fileId", fileId);
        headers.put("targetUserId", targetUserId);
        headers.put("permissionType", type.name());
        
        NettyMessage response = tcpClient.sendMessage(MessageType.MODIFY_FILE_PERMISSION_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void modifyDiskQuota(String userId, long newQuota) throws Exception {
        Map<String, Object> headers = new HashMap<>();
        headers.put("userId", userId);
        headers.put("newQuota", newQuota);
        
        NettyMessage response = tcpClient.sendMessage(MessageType.MODIFY_DISK_QUOTA_REQUEST, headers, null);
        
        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void addTransferProgressListener(FileTransferManager.TransferProgressListener listener) {
        transferManager.addProgressListener(listener);
    }

    public void removeTransferProgressListener(FileTransferManager.TransferProgressListener listener) {
        transferManager.removeProgressListener(listener);
    }

    public void pauseTransfer(String transferId) {
        transferManager.pauseTransfer(transferId);
    }

    public void resumeTransfer(String transferId) {
        transferManager.resumeTransfer(transferId);
    }

    public void cancelTransfer(String transferId) {
        transferManager.cancelTransfer(transferId);
    }

    public FileTransferManager.TransferTask getTransferTask(String transferId) {
        return transferManager.getTransferTask(transferId);
    }

    public List<FileTransferManager.TransferTask> getAllTransfers() {
        return transferManager.getAllTransfers();
    }

    public boolean ping() {
        try {
            NettyMessage response = tcpClient.sendMessage(MessageType.PING, null, null);
            return response.isSuccess();
        } catch (Exception e) {
            return false;
        }
    }

    public NettyTcpClient getTcpClient() {
        return tcpClient;
    }

    public UdpTransferClient getUdpClient() {
        return udpClient;
    }

    public NettyClientConfig getConfig() {
        return config;
    }
}
