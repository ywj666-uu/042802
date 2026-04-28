package com.distributed.server.network;

import com.distributed.common.model.*;
import com.distributed.common.protocol.*;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.config.ServerConfig;
import com.distributed.server.service.*;
import com.distributed.server.storage.DataStorageManager;

import java.io.*;
import java.net.Socket;
import java.time.LocalDateTime;
import java.util.*;

public class ClientHandler implements Runnable {
    private final Socket clientSocket;
    private final ServerConfig config;
    private final DataStorageManager storageManager;
    private final AuthService authService;
    private final FileService fileService;
    private final QuotaService quotaService;
    private final LogService logService;
    
    private ObjectInputStream in;
    private ObjectOutputStream out;
    private User currentUser;
    private boolean isRunning;
    
    private final Map<String, FileTransferSession> activeTransfers = new HashMap<>();

    public ClientHandler(Socket clientSocket, ServerConfig config, DataStorageManager storageManager,
                         AuthService authService, FileService fileService,
                         QuotaService quotaService, LogService logService) {
        this.clientSocket = clientSocket;
        this.config = config;
        this.storageManager = storageManager;
        this.authService = authService;
        this.fileService = fileService;
        this.quotaService = quotaService;
        this.logService = logService;
        this.isRunning = true;
    }

    @Override
    public void run() {
        try {
            out = new ObjectOutputStream(clientSocket.getOutputStream());
            in = new ObjectInputStream(clientSocket.getInputStream());

            while (isRunning && !clientSocket.isClosed()) {
                try {
                    Object obj = in.readObject();
                    if (obj instanceof ProtocolMessage) {
                        ProtocolMessage message = (ProtocolMessage) obj;
                        handleMessage(message);
                    }
                } catch (EOFException e) {
                    break;
                } catch (ClassNotFoundException e) {
                    System.err.println("反序列化消息失败: " + e.getMessage());
                }
            }
        } catch (IOException e) {
            if (isRunning) {
                System.err.println("客户端连接错误: " + e.getMessage());
            }
        } finally {
            cleanup();
        }
    }

    private void handleMessage(ProtocolMessage message) {
        try {
            switch (message.getType()) {
                case LOGIN_REQUEST:
                    handleLogin(message);
                    break;
                case LOGOUT_REQUEST:
                    handleLogout(message);
                    break;
                case PING:
                    handlePing(message);
                    break;
                case UPLOAD_REQUEST:
                    handleUploadRequest(message);
                    break;
                case UPLOAD_DATA:
                    handleUploadData(message);
                    break;
                case UPLOAD_COMPLETE:
                    handleUploadComplete(message);
                    break;
                case UPLOAD_RESUME_REQUEST:
                    handleUploadResumeRequest(message);
                    break;
                case DOWNLOAD_REQUEST:
                    handleDownloadRequest(message);
                    break;
                case DOWNLOAD_DATA:
                    handleDownloadData(message);
                    break;
                case DOWNLOAD_COMPLETE:
                    handleDownloadComplete(message);
                    break;
                case DOWNLOAD_RESUME_REQUEST:
                    handleDownloadResumeRequest(message);
                    break;
                case FILE_LIST_REQUEST:
                    handleFileListRequest(message);
                    break;
                case FILE_SEARCH_REQUEST:
                    handleFileSearchRequest(message);
                    break;
                case FILE_DELETE_REQUEST:
                    handleFileDeleteRequest(message);
                    break;
                case FILE_RENAME_REQUEST:
                    handleFileRenameRequest(message);
                    break;
                case GET_FILE_METADATA_REQUEST:
                    handleGetFileMetadataRequest(message);
                    break;
                case MODIFY_FILE_PERMISSION_REQUEST:
                    handleModifyFilePermissionRequest(message);
                    break;
                case CREATE_SHARE_LINK_REQUEST:
                    handleCreateShareLinkRequest(message);
                    break;
                case DELETE_SHARE_LINK_REQUEST:
                    handleDeleteShareLinkRequest(message);
                    break;
                case GET_SHARE_FILE_REQUEST:
                    handleGetShareFileRequest(message);
                    break;
                case GET_DISK_QUOTA_REQUEST:
                    handleGetDiskQuotaRequest(message);
                    break;
                case MODIFY_DISK_QUOTA_REQUEST:
                    handleModifyDiskQuotaRequest(message);
                    break;
                case GET_OPERATION_LOGS_REQUEST:
                    handleGetOperationLogsRequest(message);
                    break;
                case GET_USER_LIST_REQUEST:
                    handleGetUserListRequest(message);
                    break;
                case CREATE_USER_REQUEST:
                    handleCreateUserRequest(message);
                    break;
                case DELETE_USER_REQUEST:
                    handleDeleteUserRequest(message);
                    break;
                default:
                    sendErrorResponse(message, "未知的消息类型: " + message.getType());
            }
        } catch (Exception e) {
            System.err.println("处理消息失败: " + e.getMessage());
            sendErrorResponse(message, e.getMessage());
        }
    }

    private void handleLogin(ProtocolMessage message) {
        Map<String, Object> params = message.getParameters();
        String username = (String) params.get("username");
        String password = (String) params.get("password");

        User user = null;
        try {
            user = authService.login(username, password);
        } catch (Exception e) {
            System.err.println("登录失败: " + e.getMessage());
        }
        
        ProtocolMessage response = new ProtocolMessage(MessageType.LOGIN_RESPONSE);
        response.setRequestId(message.getRequestId());
        
        if (user != null) {
            currentUser = user;
            response.setSuccess(true);
            response.setData(user);
        } else {
            response.setSuccess(false);
            response.setErrorMessage("用户名或密码错误");
        }
        
        sendMessage(response);
    }

    private void handleLogout(ProtocolMessage message) {
        if (currentUser != null) {
            authService.logout(currentUser.getUserId());
            currentUser = null;
        }
        
        ProtocolMessage response = new ProtocolMessage(MessageType.LOGOUT_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        sendMessage(response);
        
        isRunning = false;
    }

    private void handlePing(ProtocolMessage message) {
        ProtocolMessage response = new ProtocolMessage(MessageType.PONG);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        sendMessage(response);
    }

    private void handleUploadRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileName = (String) params.get("fileName");
        long fileSize = ((Number) params.get("fileSize")).longValue();
        
        FileTransferInfo transferInfo = (FileTransferInfo) params.get("transferInfo");
        long startPosition = transferInfo != null && transferInfo.isResuming() ? transferInfo.getStartPosition() : 0;
        
        String transferId = IdGenerator.generateId();
        FileTransferSession session = new FileTransferSession(
            transferId, fileName, fileSize, TransferType.UPLOAD, currentUser.getUserId()
        );
        session.setCurrentPosition(startPosition);
        activeTransfers.put(transferId, session);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.UPLOAD_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        
        Map<String, Object> respParams = new HashMap<>();
        respParams.put("transferId", transferId);
        respParams.put("startPosition", startPosition);
        response.setParameters(respParams);
        
        sendMessage(response);
    }

    private void handleUploadData(ProtocolMessage message) throws Exception {
        Map<String, Object> params = message.getParameters();
        String transferId = (String) params.get("transferId");
        int offset = ((Number) params.get("offset")).intValue();
        byte[] data = (byte[]) params.get("data");
        
        FileTransferSession session = activeTransfers.get(transferId);
        if (session == null) {
            sendErrorResponse(message, "无效的传输会话");
            return;
        }
        
        try {
            session.writeData(data, offset);
            
            ProtocolMessage response = new ProtocolMessage(MessageType.UPLOAD_DATA);
            response.setRequestId(message.getRequestId());
            response.setSuccess(true);
            
            Map<String, Object> respParams = new HashMap<>();
            respParams.put("transferId", transferId);
            respParams.put("currentPosition", session.getCurrentPosition());
            response.setParameters(respParams);
            
            sendMessage(response);
        } catch (IOException e) {
            session.setStatus(TransferStatus.FAILED);
            session.setErrorMessage(e.getMessage());
            sendErrorResponse(message, "上传数据失败: " + e.getMessage());
        }
    }

    private void handleUploadComplete(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String transferId = (String) params.get("transferId");
        
        FileTransferSession session = activeTransfers.get(transferId);
        if (session == null) {
            sendErrorResponse(message, "无效的传输会话");
            return;
        }
        
        try {
            File tempFile = session.getTempFile();
            long actualSize = tempFile.length();
            
            if (actualSize != session.getTotalSize()) {
                tempFile.delete();
                session.setStatus(TransferStatus.FAILED);
                sendErrorResponse(message, "文件大小不匹配: 预期 " + session.getTotalSize() + " 字节, 实际 " + actualSize + " 字节");
                return;
            }
            
            FileMetadata metadata = fileService.uploadFile(
                session.getFileName(), session.getTotalSize(), currentUser.getUserId()
            );
            
            File destFile = new File(metadata.getFilePath());
            if (destFile.exists()) {
                destFile.delete();
            }
            tempFile.renameTo(destFile);
            
            session.setStatus(TransferStatus.COMPLETED);
            
            ProtocolMessage response = new ProtocolMessage(MessageType.UPLOAD_COMPLETE);
            response.setRequestId(message.getRequestId());
            response.setSuccess(true);
            response.setData(metadata);
            
            sendMessage(response);
            
        } catch (Exception e) {
            session.setStatus(TransferStatus.FAILED);
            session.setErrorMessage(e.getMessage());
            sendErrorResponse(message, "上传完成失败: " + e.getMessage());
        } finally {
            activeTransfers.remove(transferId);
            session.cleanup();
        }
    }

    private void handleUploadResumeRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileName = (String) params.get("fileName");
        long fileSize = ((Number) params.get("fileSize")).longValue();
        
        File tempFile = FileTransferSession.findTempFile(fileName, currentUser.getUserId());
        long resumePosition = 0;
        
        if (tempFile != null && tempFile.exists()) {
            resumePosition = tempFile.length();
        }
        
        String transferId = IdGenerator.generateId();
        FileTransferSession session;
        
        if (resumePosition > 0 && tempFile != null) {
            session = new FileTransferSession(
                transferId, fileName, fileSize, TransferType.UPLOAD, currentUser.getUserId(), tempFile
            );
            session.setCurrentPosition(resumePosition);
        } else {
            session = new FileTransferSession(
                transferId, fileName, fileSize, TransferType.UPLOAD, currentUser.getUserId()
            );
        }
        
        activeTransfers.put(transferId, session);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.UPLOAD_RESUME_REQUEST);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        
        Map<String, Object> respParams = new HashMap<>();
        respParams.put("transferId", transferId);
        respParams.put("resumePosition", resumePosition);
        response.setParameters(respParams);
        
        sendMessage(response);
    }

    private void handleDownloadRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileId = (String) params.get("fileId");
        
        File file = fileService.getFileForDownload(fileId, currentUser);
        FileMetadata metadata = fileService.getFileMetadata(fileId);
        
        String transferId = IdGenerator.generateId();
        FileTransferSession session = new FileTransferSession(
            transferId, metadata.getFileName(), file.length(), TransferType.DOWNLOAD, currentUser.getUserId(), file
        );
        activeTransfers.put(transferId, session);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.DOWNLOAD_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        
        Map<String, Object> respParams = new HashMap<>();
        respParams.put("transferId", transferId);
        respParams.put("fileName", metadata.getFileName());
        respParams.put("fileSize", file.length());
        respParams.put("bufferSize", config.getBufferSize());
        response.setParameters(respParams);
        response.setData(metadata);
        
        sendMessage(response);
    }

    private void handleDownloadData(ProtocolMessage message) throws Exception {
        Map<String, Object> params = message.getParameters();
        String transferId = (String) params.get("transferId");
        int bufferSize = params.containsKey("bufferSize") ? 
            ((Number) params.get("bufferSize")).intValue() : config.getBufferSize();
        
        FileTransferSession session = activeTransfers.get(transferId);
        if (session == null) {
            sendErrorResponse(message, "无效的传输会话");
            return;
        }
        
        try {
            byte[] data = session.readData(bufferSize);
            
            ProtocolMessage response = new ProtocolMessage(MessageType.DOWNLOAD_DATA);
            response.setRequestId(message.getRequestId());
            response.setSuccess(true);
            
            Map<String, Object> respParams = new HashMap<>();
            respParams.put("transferId", transferId);
            respParams.put("currentPosition", session.getCurrentPosition());
            respParams.put("data", data);
            respParams.put("isLastChunk", session.isComplete());
            response.setParameters(respParams);
            
            sendMessage(response);
            
            if (session.isComplete()) {
                session.setStatus(TransferStatus.COMPLETED);
                activeTransfers.remove(transferId);
                session.cleanup();
            }
            
        } catch (IOException e) {
            session.setStatus(TransferStatus.FAILED);
            session.setErrorMessage(e.getMessage());
            sendErrorResponse(message, "下载数据失败: " + e.getMessage());
        }
    }

    private void handleDownloadComplete(ProtocolMessage message) throws Exception {
        Map<String, Object> params = message.getParameters();
        String transferId = (String) params.get("transferId");
        
        FileTransferSession session = activeTransfers.remove(transferId);
        if (session != null) {
            session.cleanup();
        }
        
        ProtocolMessage response = new ProtocolMessage(MessageType.DOWNLOAD_COMPLETE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        sendMessage(response);
    }

    private void handleDownloadResumeRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileId = (String) params.get("fileId");
        long resumePosition = ((Number) params.get("resumePosition")).longValue();
        
        File file = fileService.getFileForDownload(fileId, currentUser);
        FileMetadata metadata = fileService.getFileMetadata(fileId);
        
        if (resumePosition >= file.length()) {
            sendErrorResponse(message, "续传位置超出文件大小");
            return;
        }
        
        String transferId = IdGenerator.generateId();
        FileTransferSession session = new FileTransferSession(
            transferId, metadata.getFileName(), file.length(), TransferType.DOWNLOAD, currentUser.getUserId(), file
        );
        session.setCurrentPosition(resumePosition);
        activeTransfers.put(transferId, session);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.DOWNLOAD_RESUME_REQUEST);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        
        Map<String, Object> respParams = new HashMap<>();
        respParams.put("transferId", transferId);
        respParams.put("fileName", metadata.getFileName());
        respParams.put("fileSize", file.length());
        respParams.put("resumePosition", resumePosition);
        respParams.put("bufferSize", config.getBufferSize());
        response.setParameters(respParams);
        
        sendMessage(response);
    }

    private void handleFileListRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        List<FileMetadata> files;
        if (currentUser.isAdmin()) {
            files = fileService.getAllFiles();
        } else {
            files = fileService.getUserFiles(currentUser.getUserId());
        }
        
        ProtocolMessage response = new ProtocolMessage(MessageType.FILE_LIST_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        response.setData(files);
        sendMessage(response);
    }

    private void handleFileSearchRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String keyword = (String) params.get("keyword");
        String categoryStr = (String) params.get("category");
        
        List<FileMetadata> files;
        
        if (categoryStr != null && !categoryStr.isEmpty()) {
            FileCategory category = FileCategory.valueOf(categoryStr);
            if (currentUser.isAdmin()) {
                files = fileService.searchFilesByCategory(category);
            } else {
                files = fileService.searchFilesByCategory(category, currentUser.getUserId());
            }
        } else {
            if (currentUser.isAdmin()) {
                files = fileService.searchFiles(keyword);
            } else {
                files = fileService.searchFiles(keyword, currentUser.getUserId());
            }
        }
        
        ProtocolMessage response = new ProtocolMessage(MessageType.FILE_SEARCH_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        response.setData(files);
        sendMessage(response);
    }

    private void handleFileDeleteRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileId = (String) params.get("fileId");
        
        boolean success = fileService.deleteFile(fileId, currentUser);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.FILE_DELETE_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(success);
        
        if (!success) {
            response.setErrorMessage("删除文件失败");
        }
        
        sendMessage(response);
    }

    private void handleFileRenameRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileId = (String) params.get("fileId");
        String newName = (String) params.get("newName");
        
        boolean success = fileService.renameFile(fileId, newName, currentUser);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.FILE_RENAME_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(success);
        
        if (!success) {
            response.setErrorMessage("重命名文件失败");
        }
        
        sendMessage(response);
    }

    private void handleGetFileMetadataRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileId = (String) params.get("fileId");
        
        FileMetadata metadata = fileService.getFileMetadata(fileId);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.GET_FILE_METADATA_RESPONSE);
        response.setRequestId(message.getRequestId());
        
        if (metadata != null) {
            if (storageManager.canRead(fileId, currentUser.getUserId(), currentUser)) {
                response.setSuccess(true);
                response.setData(metadata);
            } else {
                response.setSuccess(false);
                response.setErrorMessage("没有权限查看此文件");
            }
        } else {
            response.setSuccess(false);
            response.setErrorMessage("文件不存在");
        }
        
        sendMessage(response);
    }

    private void handleModifyFilePermissionRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileId = (String) params.get("fileId");
        String targetUserId = (String) params.get("targetUserId");
        String permissionTypeStr = (String) params.get("permissionType");
        
        PermissionType permissionType = PermissionType.valueOf(permissionTypeStr);
        fileService.setFilePermission(fileId, targetUserId, permissionType, currentUser);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.MODIFY_FILE_PERMISSION_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        sendMessage(response);
    }

    private void handleCreateShareLinkRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String fileId = (String) params.get("fileId");
        int maxDownloads = params.containsKey("maxDownloads") ? 
            ((Number) params.get("maxDownloads")).intValue() : 0;
        
        ShareLink shareLink = fileService.createShareLink(fileId, currentUser, maxDownloads);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.CREATE_SHARE_LINK_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        response.setData(shareLink);
        sendMessage(response);
    }

    private void handleDeleteShareLinkRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String linkId = (String) params.get("linkId");
        
        boolean success = fileService.deleteShareLink(linkId, currentUser);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.DELETE_SHARE_LINK_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(success);
        
        if (!success) {
            response.setErrorMessage("删除分享链接失败");
        }
        
        sendMessage(response);
    }

    private void handleGetShareFileRequest(ProtocolMessage message) throws Exception {
        Map<String, Object> params = message.getParameters();
        String shareCode = (String) params.get("shareCode");
        
        FileMetadata metadata = fileService.getFileByShareCode(shareCode);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.GET_SHARE_FILE_RESPONSE);
        response.setRequestId(message.getRequestId());
        
        if (metadata != null) {
            response.setSuccess(true);
            response.setData(metadata);
            
            Map<String, Object> respParams = new HashMap<>();
            respParams.put("fileId", metadata.getFileId());
            respParams.put("fileName", metadata.getFileName());
            response.setParameters(respParams);
        } else {
            response.setSuccess(false);
            response.setErrorMessage("无效的分享链接或已过期");
        }
        
        sendMessage(response);
    }

    private void handleGetDiskQuotaRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String userId = params != null && params.containsKey("userId") ? 
            (String) params.get("userId") : currentUser.getUserId();
        
        if (!currentUser.isAdmin() && !userId.equals(currentUser.getUserId())) {
            sendErrorResponse(message, "只有管理员可以查看其他用户的配额");
            return;
        }
        
        DiskQuota quota = quotaService.getUserQuota(userId);
        long usedSpace = quotaService.getUserUsedSpace(userId);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.GET_DISK_QUOTA_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        
        Map<String, Object> respParams = new HashMap<>();
        respParams.put("quota", quota);
        respParams.put("usedSpace", usedSpace);
        response.setParameters(respParams);
        
        sendMessage(response);
    }

    private void handleModifyDiskQuotaRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String userId = (String) params.get("userId");
        long newQuota = ((Number) params.get("newQuota")).longValue();
        
        DiskQuota quota = quotaService.modifyQuota(userId, newQuota, currentUser);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.MODIFY_DISK_QUOTA_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        response.setData(quota);
        sendMessage(response);
    }

    private void handleGetOperationLogsRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> params = message.getParameters();
        String filterUserId = params != null && params.containsKey("userId") ? 
            (String) params.get("userId") : null;
        String operationType = params != null && params.containsKey("operationType") ? 
            (String) params.get("operationType") : null;
        Boolean success = params != null && params.containsKey("success") ? 
            (Boolean) params.get("success") : null;
        
        List<OperationLog> logs = logService.filterLogs(currentUser, filterUserId, operationType, success);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.GET_OPERATION_LOGS_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        response.setData(logs);
        sendMessage(response);
    }

    private void handleGetUserListRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        if (!currentUser.isAdmin()) {
            sendErrorResponse(message, "只有管理员可以查看用户列表");
            return;
        }
        
        List<User> users = storageManager.getAllUsers();
        
        ProtocolMessage response = new ProtocolMessage(MessageType.GET_USER_LIST_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        response.setData(users);
        sendMessage(response);
    }

    private void handleCreateUserRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        if (!currentUser.isAdmin()) {
            sendErrorResponse(message, "只有管理员可以创建用户");
            return;
        }
        
        Map<String, Object> params = message.getParameters();
        String username = (String) params.get("username");
        String password = (String) params.get("password");
        String roleStr = (String) params.get("role");
        
        UserRole role = roleStr != null ? UserRole.valueOf(roleStr) : UserRole.NORMAL;
        
        if (storageManager.hasUser(username)) {
            sendErrorResponse(message, "用户名已存在");
            return;
        }
        
        User user = storageManager.createUser(username, password, role);
        storageManager.createDiskQuota(user.getUserId(), config.getDefaultDiskQuota());
        
        ProtocolMessage response = new ProtocolMessage(MessageType.CREATE_USER_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(true);
        response.setData(user);
        sendMessage(response);
    }

    private void handleDeleteUserRequest(ProtocolMessage message) throws Exception {
        checkAuthentication();
        
        if (!currentUser.isAdmin()) {
            sendErrorResponse(message, "只有管理员可以删除用户");
            return;
        }
        
        Map<String, Object> params = message.getParameters();
        String userId = (String) params.get("userId");
        
        if (userId.equals(currentUser.getUserId())) {
            sendErrorResponse(message, "不能删除自己的账户");
            return;
        }
        
        boolean success = storageManager.deleteUser(userId);
        
        ProtocolMessage response = new ProtocolMessage(MessageType.DELETE_USER_RESPONSE);
        response.setRequestId(message.getRequestId());
        response.setSuccess(success);
        
        if (!success) {
            response.setErrorMessage("删除用户失败");
        }
        
        sendMessage(response);
    }

    private void checkAuthentication() throws Exception {
        if (currentUser == null) {
            throw new Exception("用户未登录");
        }
    }

    private void sendMessage(ProtocolMessage message) {
        try {
            out.writeObject(message);
            out.flush();
        } catch (IOException e) {
            System.err.println("发送消息失败: " + e.getMessage());
        }
    }

    private void sendErrorResponse(ProtocolMessage request, String errorMessage) {
        ProtocolMessage response = new ProtocolMessage(MessageType.ERROR);
        response.setRequestId(request.getRequestId());
        response.setSuccess(false);
        response.setErrorMessage(errorMessage);
        sendMessage(response);
    }

    private void cleanup() {
        isRunning = false;
        currentUser = null;
        
        for (FileTransferSession session : activeTransfers.values()) {
            session.cleanup();
        }
        activeTransfers.clear();
        
        try {
            if (out != null) out.close();
            if (in != null) in.close();
            if (clientSocket != null && !clientSocket.isClosed()) {
                clientSocket.close();
            }
        } catch (IOException e) {
            System.err.println("清理资源失败: " + e.getMessage());
        }
        
        System.out.println("客户端连接已关闭: " + clientSocket.getInetAddress().getHostAddress());
    }
}
