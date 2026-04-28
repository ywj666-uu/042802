package com.distributed.server.network;

import com.distributed.common.model.*;
import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.NettyMessage;
import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.manager.ChannelManager;
import com.distributed.server.service.*;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.*;

public class NettyServerHandler extends SimpleChannelInboundHandler<NettyMessage> {
    private static final Logger logger = LogManager.getLogger(NettyServerHandler.class);
    
    private final AuthService authService;
    private final FileService fileService;
    private final QuotaService quotaService;
    private final LogService logService;
    private final UdpTransferService udpTransferService;
    private final NettyServerConfig config;
    private final ChannelManager channelManager;
    
    private User currentUser;
    private String clientAddress;
    private Channel channel;

    public NettyServerHandler(AuthService authService, FileService fileService,
                               QuotaService quotaService, LogService logService,
                               UdpTransferService udpTransferService, NettyServerConfig config,
                               ChannelManager channelManager) {
        this.authService = authService;
        this.fileService = fileService;
        this.quotaService = quotaService;
        this.logService = logService;
        this.udpTransferService = udpTransferService;
        this.config = config;
        this.channelManager = channelManager;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        this.channel = ctx.channel();
        clientAddress = ctx.channel().remoteAddress().toString();
        logger.info("新客户端连接: " + clientAddress);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        logger.info("客户端断开连接: " + clientAddress);
        if (currentUser != null) {
            channelManager.unbindUser(channel);
            authService.logout(currentUser.getUserId());
            currentUser = null;
        }
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, NettyMessage message) {
        try {
            NettyMessage response = handleMessage(message);
            ctx.writeAndFlush(response);
        } catch (Exception e) {
            logger.error("处理消息失败: " + e.getMessage(), e);
            NettyMessage errorResponse = NettyMessage.createErrorResponse(message, e.getMessage());
            ctx.writeAndFlush(errorResponse);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("通道异常: " + cause.getMessage(), cause);
        ctx.close();
    }

    private NettyMessage handleMessage(NettyMessage message) throws Exception {
        MessageType type = message.getType();
        logger.debug("收到消息: " + type);
        
        switch (type) {
            case LOGIN_REQUEST:
                return handleLogin(message);
            case LOGOUT_REQUEST:
                return handleLogout(message);
            case PING:
                return handlePing(message);
            case UPLOAD_REQUEST:
                return handleUploadRequest(message);
            case DOWNLOAD_REQUEST:
                return handleDownloadRequest(message);
            case FILE_LIST_REQUEST:
                return handleFileListRequest(message);
            case FILE_SEARCH_REQUEST:
                return handleFileSearchRequest(message);
            case FILE_DELETE_REQUEST:
                return handleFileDeleteRequest(message);
            case FILE_RENAME_REQUEST:
                return handleFileRenameRequest(message);
            case CREATE_SHARE_LINK_REQUEST:
                return handleCreateShareLink(message);
            case DELETE_SHARE_LINK_REQUEST:
                return handleDeleteShareLink(message);
            case GET_SHARE_FILE_REQUEST:
                return handleGetShareFile(message);
            case GET_DISK_QUOTA_REQUEST:
                return handleGetDiskQuota(message);
            case MODIFY_DISK_QUOTA_REQUEST:
                return handleModifyDiskQuota(message);
            case GET_OPERATION_LOGS_REQUEST:
                return handleGetOperationLogs(message);
            case GET_USER_LIST_REQUEST:
                return handleGetUserList(message);
            case CREATE_USER_REQUEST:
                return handleCreateUser(message);
            case DELETE_USER_REQUEST:
                return handleDeleteUser(message);
            case GET_FILE_METADATA_REQUEST:
                return handleGetFileMetadata(message);
            case MODIFY_FILE_PERMISSION_REQUEST:
                return handleModifyFilePermission(message);
            default:
                throw new Exception("未知的消息类型: " + type);
        }
    }

    private NettyMessage handleLogin(NettyMessage message) throws Exception {
        Map<String, Object> headers = message.getHeaders();
        String username = (String) headers.get("username");
        String password = (String) headers.get("password");
        
        User user = authService.login(username, password);
        
        if (user != null) {
            currentUser = user;
            
            channelManager.bindUser(channel, user);
            
            NettyMessage response = NettyMessage.createResponse(message, true, user);
            response.addHeader("userId", user.getUserId());
            response.addHeader("role", user.getRole().name());
            logger.info("用户登录成功: " + username);
            
            broadcastUserOnline(user);
            
            return response;
        } else {
            throw new Exception("用户名或密码错误");
        }
    }

    private NettyMessage handleLogout(NettyMessage message) {
        if (currentUser != null) {
            channelManager.unbindUser(channel);
            authService.logout(currentUser.getUserId());
            logger.info("用户登出: " + currentUser.getUsername());
            
            broadcastUserOffline(currentUser);
            
            currentUser = null;
        }
        return NettyMessage.createResponse(message, true, null);
    }

    private NettyMessage handlePing(NettyMessage message) {
        NettyMessage response = NettyMessage.createResponse(message, true, "PONG");
        if (currentUser != null) {
            response.addHeader("userId", currentUser.getUserId());
            response.addHeader("onlineCount", channelManager.getOnlineUserCount());
        }
        return response;
    }

    private void checkAuthentication() throws Exception {
        if (currentUser == null) {
            throw new Exception("用户未登录");
        }
    }

    private NettyMessage handleUploadRequest(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String fileName = (String) headers.get("fileName");
        long fileSize = ((Number) headers.get("fileSize")).longValue();
        String fileType = (String) headers.get("fileType");
        
        long resumeOffset = 0;
        if (headers.containsKey("resumeOffset")) {
            resumeOffset = ((Number) headers.get("resumeOffset")).longValue();
        }
        
        UdpTransferSession session = udpTransferService.createUploadSession(
            fileName, fileSize, currentUser.getUserId(), resumeOffset
        );
        
        Map<String, Object> responseData = new HashMap<>();
        responseData.put("sessionId", session.getSessionId());
        responseData.put("serverUdpPort", config.getUdpPort());
        responseData.put("blockSize", config.getBlockSize());
        responseData.put("windowSize", config.getWindowSize());
        responseData.put("resumeOffset", session.getTransferredSize());
        
        NettyMessage response = NettyMessage.createResponse(message, true, responseData);
        logger.info("上传会话创建: " + session.getSessionId() + ", 文件: " + fileName);
        return response;
    }

    private NettyMessage handleDownloadRequest(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String fileId = (String) headers.get("fileId");
        long resumeOffset = 0;
        if (headers.containsKey("resumeOffset")) {
            resumeOffset = ((Number) headers.get("resumeOffset")).longValue();
        }
        
        UdpTransferSession session = udpTransferService.createDownloadSession(
            fileId, currentUser.getUserId(), resumeOffset
        );
        
        Map<String, Object> responseData = new HashMap<>();
        responseData.put("sessionId", session.getSessionId());
        responseData.put("serverUdpPort", config.getUdpPort());
        responseData.put("blockSize", config.getBlockSize());
        responseData.put("windowSize", config.getWindowSize());
        responseData.put("fileSize", session.getTotalSize());
        responseData.put("fileName", session.getFileName());
        responseData.put("resumeOffset", session.getTransferredSize());
        
        NettyMessage response = NettyMessage.createResponse(message, true, responseData);
        logger.info("下载会话创建: " + session.getSessionId() + ", 文件ID: " + fileId);
        return response;
    }

    private NettyMessage handleFileListRequest(NettyMessage message) throws Exception {
        checkAuthentication();
        
        List<FileMetadata> files;
        if (currentUser.isAdmin()) {
            files = fileService.getAllFiles();
        } else {
            files = fileService.getUserFiles(currentUser.getUserId());
        }
        
        return NettyMessage.createResponse(message, true, files);
    }

    private NettyMessage handleFileSearchRequest(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String keyword = (String) headers.get("keyword");
        String categoryStr = (String) headers.get("category");
        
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
        
        return NettyMessage.createResponse(message, true, files);
    }

    private NettyMessage handleFileDeleteRequest(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String fileId = (String) headers.get("fileId");
        
        boolean success = fileService.deleteFile(fileId, currentUser);
        
        return NettyMessage.createResponse(message, success, null);
    }

    private NettyMessage handleFileRenameRequest(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String fileId = (String) headers.get("fileId");
        String newName = (String) headers.get("newName");
        
        boolean success = fileService.renameFile(fileId, newName, currentUser);
        
        return NettyMessage.createResponse(message, success, null);
    }

    private NettyMessage handleCreateShareLink(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String fileId = (String) headers.get("fileId");
        int maxDownloads = headers.containsKey("maxDownloads") ? 
            ((Number) headers.get("maxDownloads")).intValue() : 0;
        
        ShareLink link = fileService.createShareLink(fileId, currentUser, maxDownloads);
        
        return NettyMessage.createResponse(message, true, link);
    }

    private NettyMessage handleDeleteShareLink(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String linkId = (String) headers.get("linkId");
        
        boolean success = fileService.deleteShareLink(linkId, currentUser);
        
        return NettyMessage.createResponse(message, success, null);
    }

    private NettyMessage handleGetShareFile(NettyMessage message) throws Exception {
        Map<String, Object> headers = message.getHeaders();
        String shareCode = (String) headers.get("shareCode");
        
        FileMetadata metadata = fileService.getFileByShareCode(shareCode);
        
        if (metadata != null) {
            return NettyMessage.createResponse(message, true, metadata);
        } else {
            throw new Exception("无效的分享链接或已过期");
        }
    }

    private NettyMessage handleGetDiskQuota(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String userId = headers.containsKey("userId") ? 
            (String) headers.get("userId") : currentUser.getUserId();
        
        if (!currentUser.isAdmin() && !userId.equals(currentUser.getUserId())) {
            throw new Exception("只有管理员可以查看其他用户的配额");
        }
        
        DiskQuota quota = quotaService.getUserQuota(userId);
        long usedSpace = quotaService.getUserUsedSpace(userId);
        
        Map<String, Object> result = new HashMap<>();
        result.put("quota", quota);
        result.put("usedSpace", usedSpace);
        
        return NettyMessage.createResponse(message, true, result);
    }

    private NettyMessage handleModifyDiskQuota(NettyMessage message) throws Exception {
        checkAuthentication();
        
        if (!currentUser.isAdmin()) {
            throw new Exception("只有管理员可以修改磁盘配额");
        }
        
        Map<String, Object> headers = message.getHeaders();
        String userId = (String) headers.get("userId");
        long newQuota = ((Number) headers.get("newQuota")).longValue();
        
        quotaService.modifyQuota(userId, newQuota, currentUser);
        
        return NettyMessage.createResponse(message, true, null);
    }

    private NettyMessage handleGetOperationLogs(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String userId = (String) headers.get("userId");
        String operationType = (String) headers.get("operationType");
        Boolean success = (Boolean) headers.get("success");
        
        List<OperationLog> logs = logService.filterLogs(currentUser, userId, operationType, success);
        
        return NettyMessage.createResponse(message, true, logs);
    }

    private NettyMessage handleGetUserList(NettyMessage message) throws Exception {
        checkAuthentication();
        
        if (!currentUser.isAdmin()) {
            throw new Exception("只有管理员可以查看用户列表");
        }
        
        List<User> users = authService.getAllUsers();
        
        return NettyMessage.createResponse(message, true, users);
    }

    private NettyMessage handleCreateUser(NettyMessage message) throws Exception {
        checkAuthentication();
        
        if (!currentUser.isAdmin()) {
            throw new Exception("只有管理员可以创建用户");
        }
        
        Map<String, Object> headers = message.getHeaders();
        String username = (String) headers.get("username");
        String password = (String) headers.get("password");
        String roleStr = (String) headers.get("role");
        
        UserRole role = roleStr != null ? UserRole.valueOf(roleStr) : UserRole.NORMAL;
        
        User user = authService.createUser(username, password, role, config);
        
        return NettyMessage.createResponse(message, true, user);
    }

    private NettyMessage handleDeleteUser(NettyMessage message) throws Exception {
        checkAuthentication();
        
        if (!currentUser.isAdmin()) {
            throw new Exception("只有管理员可以删除用户");
        }
        
        Map<String, Object> headers = message.getHeaders();
        String userId = (String) headers.get("userId");
        
        if (userId.equals(currentUser.getUserId())) {
            throw new Exception("不能删除自己的账户");
        }
        
        boolean success = authService.deleteUser(userId);
        
        return NettyMessage.createResponse(message, success, null);
    }

    private NettyMessage handleGetFileMetadata(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String fileId = (String) headers.get("fileId");
        
        FileMetadata metadata = fileService.getFileMetadata(fileId);
        
        if (metadata == null) {
            throw new Exception("文件不存在");
        }
        
        if (!fileService.canRead(fileId, currentUser)) {
            throw new Exception("没有权限查看此文件");
        }
        
        return NettyMessage.createResponse(message, true, metadata);
    }

    private NettyMessage handleModifyFilePermission(NettyMessage message) throws Exception {
        checkAuthentication();
        
        Map<String, Object> headers = message.getHeaders();
        String fileId = (String) headers.get("fileId");
        String targetUserId = (String) headers.get("targetUserId");
        String permissionTypeStr = (String) headers.get("permissionType");
        
        PermissionType permissionType = PermissionType.valueOf(permissionTypeStr);
        
        fileService.setFilePermission(fileId, targetUserId, permissionType, currentUser);
        
        return NettyMessage.createResponse(message, true, null);
    }

    private void broadcastUserOnline(User user) {
        try {
            NettyMessage notification = new NettyMessage(MessageType.USER_ONLINE_NOTIFICATION);
            notification.addHeader("userId", user.getUserId());
            notification.addHeader("username", user.getUsername());
            notification.addHeader("timestamp", System.currentTimeMillis());
            
            Map<String, Object> notifyData = new HashMap<>();
            notifyData.put("userId", user.getUserId());
            notifyData.put("username", user.getUsername());
            notifyData.put("onlineCount", channelManager.getOnlineUserCount());
            notification.setBody(notifyData);
            
            channelManager.sendToAllExcept(user.getUserId(), notification);
            logger.debug("已广播用户上线通知: " + user.getUsername());
            
        } catch (Exception e) {
            logger.warn("广播用户上线通知失败: " + e.getMessage());
        }
    }

    private void broadcastUserOffline(User user) {
        try {
            NettyMessage notification = new NettyMessage(MessageType.USER_OFFLINE_NOTIFICATION);
            notification.addHeader("userId", user.getUserId());
            notification.addHeader("username", user.getUsername());
            notification.addHeader("timestamp", System.currentTimeMillis());
            
            Map<String, Object> notifyData = new HashMap<>();
            notifyData.put("userId", user.getUserId());
            notifyData.put("username", user.getUsername());
            notifyData.put("onlineCount", channelManager.getOnlineUserCount());
            notification.setBody(notifyData);
            
            channelManager.sendToAllExcept(user.getUserId(), notification);
            logger.debug("已广播用户下线通知: " + user.getUsername());
            
        } catch (Exception e) {
            logger.warn("广播用户下线通知失败: " + e.getMessage());
        }
    }
}
