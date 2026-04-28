package com.distributed.client.service;

import com.distributed.client.config.ClientConfig;
import com.distributed.client.network.TcpClient;
import com.distributed.common.model.*;
import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.ProtocolMessage;

import java.io.File;
import java.util.*;

public class ClientService {
    private final TcpClient tcpClient;
    private final FileTransferManager transferManager;
    private User currentUser;

    public ClientService(ClientConfig config) {
        this.tcpClient = new TcpClient(config);
        this.transferManager = new FileTransferManager(tcpClient, config);
    }

    public boolean connect() throws Exception {
        return tcpClient.connect();
    }

    public void disconnect() {
        if (currentUser != null) {
            try {
                logout();
            } catch (Exception e) {
            }
        }
        tcpClient.disconnect();
    }

    public User login(String username, String password) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("username", username);
        params.put("password", password);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.LOGIN_REQUEST, params, null);

        if (response.isSuccess()) {
            currentUser = (User) response.getData();
            return currentUser;
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void logout() throws Exception {
        if (currentUser != null) {
            ProtocolMessage response = tcpClient.sendMessage(MessageType.LOGOUT_REQUEST, null, null);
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

    public List<FileMetadata> getFileList() throws Exception {
        ProtocolMessage response = tcpClient.sendMessage(MessageType.FILE_LIST_REQUEST, null, null);

        if (response.isSuccess()) {
            return (List<FileMetadata>) response.getData();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public List<FileMetadata> searchFiles(String keyword) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("keyword", keyword);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.FILE_SEARCH_REQUEST, params, null);

        if (response.isSuccess()) {
            return (List<FileMetadata>) response.getData();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public List<FileMetadata> searchFilesByCategory(FileCategory category) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("category", category.name());

        ProtocolMessage response = tcpClient.sendMessage(MessageType.FILE_SEARCH_REQUEST, params, null);

        if (response.isSuccess()) {
            return (List<FileMetadata>) response.getData();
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
        Map<String, Object> params = new HashMap<>();
        params.put("fileId", fileId);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.FILE_DELETE_REQUEST, params, null);

        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void renameFile(String fileId, String newName) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("fileId", fileId);
        params.put("newName", newName);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.FILE_RENAME_REQUEST, params, null);

        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public FileMetadata getFileMetadata(String fileId) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("fileId", fileId);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.GET_FILE_METADATA_REQUEST, params, null);

        if (response.isSuccess()) {
            return (FileMetadata) response.getData();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public ShareLink createShareLink(String fileId, int maxDownloads) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("fileId", fileId);
        params.put("maxDownloads", maxDownloads);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.CREATE_SHARE_LINK_REQUEST, params, null);

        if (response.isSuccess()) {
            return (ShareLink) response.getData();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void deleteShareLink(String linkId) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("linkId", linkId);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.DELETE_SHARE_LINK_REQUEST, params, null);

        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public FileMetadata getFileByShareCode(String shareCode) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("shareCode", shareCode);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.GET_SHARE_FILE_REQUEST, params, null);

        if (response.isSuccess()) {
            return (FileMetadata) response.getData();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public DiskQuota getDiskQuota() throws Exception {
        return getDiskQuota(currentUser.getUserId());
    }

    public DiskQuota getDiskQuota(String userId) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("userId", userId);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.GET_DISK_QUOTA_REQUEST, params, null);

        if (response.isSuccess()) {
            Map<String, Object> data = (Map<String, Object>) response.getParameters();
            return (DiskQuota) data.get("quota");
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public long getUsedSpace() throws Exception {
        return getUsedSpace(currentUser.getUserId());
    }

    public long getUsedSpace(String userId) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("userId", userId);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.GET_DISK_QUOTA_REQUEST, params, null);

        if (response.isSuccess()) {
            Map<String, Object> data = (Map<String, Object>) response.getParameters();
            return (Long) data.get("usedSpace");
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public List<OperationLog> getOperationLogs() throws Exception {
        return getOperationLogs(null, null, null);
    }

    public List<OperationLog> getOperationLogs(String userId, String operationType, Boolean success) throws Exception {
        Map<String, Object> params = new HashMap<>();
        if (userId != null) params.put("userId", userId);
        if (operationType != null) params.put("operationType", operationType);
        if (success != null) params.put("success", success);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.GET_OPERATION_LOGS_REQUEST, params, null);

        if (response.isSuccess()) {
            return (List<OperationLog>) response.getData();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public List<User> getUserList() throws Exception {
        ProtocolMessage response = tcpClient.sendMessage(MessageType.GET_USER_LIST_REQUEST, null, null);

        if (response.isSuccess()) {
            return (List<User>) response.getData();
        } else {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void createUser(String username, String password, UserRole role) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("username", username);
        params.put("password", password);
        params.put("role", role.name());

        ProtocolMessage response = tcpClient.sendMessage(MessageType.CREATE_USER_REQUEST, params, null);

        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void deleteUser(String userId) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("userId", userId);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.DELETE_USER_REQUEST, params, null);

        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void setFilePermission(String fileId, String targetUserId, PermissionType type) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("fileId", fileId);
        params.put("targetUserId", targetUserId);
        params.put("permissionType", type.name());

        ProtocolMessage response = tcpClient.sendMessage(MessageType.MODIFY_FILE_PERMISSION_REQUEST, params, null);

        if (!response.isSuccess()) {
            throw new Exception(response.getErrorMessage());
        }
    }

    public void modifyDiskQuota(String userId, long newQuota) throws Exception {
        Map<String, Object> params = new HashMap<>();
        params.put("userId", userId);
        params.put("newQuota", newQuota);

        ProtocolMessage response = tcpClient.sendMessage(MessageType.MODIFY_DISK_QUOTA_REQUEST, params, null);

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
        return tcpClient.ping();
    }
}
