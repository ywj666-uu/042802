package com.distributed.server.service;

import com.distributed.common.model.OperationLog;
import com.distributed.common.model.OperationType;
import com.distributed.common.model.User;
import com.distributed.common.model.UserRole;
import com.distributed.common.util.SecurityUtil;
import com.distributed.server.config.ServerConfig;
import com.distributed.server.storage.DataStorageManager;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class AuthService {
    private final DataStorageManager storageManager;
    private final Map<String, User> activeSessions = new ConcurrentHashMap<>();

    public AuthService(DataStorageManager storageManager, ServerConfig config) {
        this.storageManager = storageManager;
        initAdminAccount(config);
    }

    private void initAdminAccount(ServerConfig config) {
        if (!storageManager.hasUser(config.getAdminUsername())) {
            User admin = storageManager.createUser(
                config.getAdminUsername(),
                config.getAdminPassword(),
                UserRole.ADMIN
            );
            storageManager.createDiskQuota(admin.getUserId(), 100 * 1024 * 1024 * 1024L);
            System.out.println("管理员账户已创建: " + config.getAdminUsername());
        }
    }

    public User login(String username, String password) {
        User user = storageManager.getUserByUsername(username);
        
        if (user == null) {
            logOperation(null, username, OperationType.LOGIN, false, "用户不存在");
            return null;
        }

        if (!user.isActive()) {
            logOperation(user, username, OperationType.LOGIN, false, "账户已被禁用");
            return null;
        }

        if (!SecurityUtil.verifyPassword(password, user.getPassword())) {
            logOperation(user, username, OperationType.LOGIN, false, "密码错误");
            return null;
        }

        user.setLastLoginTime(LocalDateTime.now());
        storageManager.updateUser(user);
        activeSessions.put(user.getUserId(), user);
        
        logOperation(user, username, OperationType.LOGIN, true, null);
        return user;
    }

    public void logout(String userId) {
        User user = activeSessions.remove(userId);
        if (user != null) {
            logOperation(user, user.getUsername(), OperationType.LOGOUT, true, null);
        }
    }

    public boolean isAuthenticated(String userId) {
        return activeSessions.containsKey(userId);
    }

    public User getActiveUser(String userId) {
        return activeSessions.get(userId);
    }

    public User register(String username, String password, ServerConfig config) {
        if (storageManager.hasUser(username)) {
            return null;
        }

        User user = storageManager.createUser(username, password, UserRole.NORMAL);
        storageManager.createDiskQuota(user.getUserId(), config.getDefaultDiskQuota());
        
        logOperation(user, username, OperationType.CREATE_USER, true, "新用户注册");
        return user;
    }

    private void logOperation(User user, String username, OperationType type, boolean success, String errorMsg) {
        OperationLog log = new OperationLog();
        if (user != null) {
            log.setUserId(user.getUserId());
            log.setUsername(user.getUsername());
        } else {
            log.setUsername(username);
        }
        log.setOperationType(type);
        log.setSuccess(success);
        log.setErrorMessage(errorMsg);
        log.setDescription(type.getDescription());
        storageManager.addOperationLog(log);
    }
}
