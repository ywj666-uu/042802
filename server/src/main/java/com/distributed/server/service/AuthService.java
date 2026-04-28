package com.distributed.server.service;

import com.distributed.common.model.*;
import com.distributed.common.util.SecurityUtil;
import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.storage.dao.*;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public class AuthService {
    private static final Logger logger = LogManager.getLogger(AuthService.class);
    
    private final UserDao userDao;
    private final DiskQuotaDao quotaDao;
    private final OperationLogDao logDao;
    private final NettyServerConfig config;
    
    private final Map<String, User> activeSessions = new ConcurrentHashMap<>();

    public AuthService(UserDao userDao, DiskQuotaDao quotaDao, 
                       OperationLogDao logDao, NettyServerConfig config) {
        this.userDao = userDao;
        this.quotaDao = quotaDao;
        this.logDao = logDao;
        this.config = config;
        
        initAdminAccount();
    }

    private void initAdminAccount() {
        try {
            if (!userDao.existsByUsername(config.getAdminUsername())) {
                User admin = userDao.createUser(
                    config.getAdminUsername(),
                    config.getAdminPassword(),
                    UserRole.ADMIN
                );
                quotaDao.createQuota(admin.getUserId(), 100L * 1024 * 1024 * 1024);
                logger.info("管理员账户已创建: " + config.getAdminUsername());
            }
        } catch (SQLException e) {
            logger.error("初始化管理员账户失败", e);
        }
    }

    public User login(String username, String password) throws Exception {
        Optional<User> userOpt = userDao.findByUsername(username);
        
        if (userOpt.isEmpty()) {
            logOperation(null, username, OperationType.LOGIN, false, "用户不存在");
            throw new Exception("用户不存在");
        }

        User user = userOpt.get();
        
        if (!user.isActive()) {
            logOperation(user, username, OperationType.LOGIN, false, "账户已被禁用");
            throw new Exception("账户已被禁用");
        }

        if (!SecurityUtil.verifyPassword(password, user.getPassword())) {
            logOperation(user, username, OperationType.LOGIN, false, "密码错误");
            throw new Exception("密码错误");
        }

        user.setLastLoginTime(LocalDateTime.now());
        userDao.update(user);
        
        activeSessions.put(user.getUserId(), user);
        
        logOperation(user, username, OperationType.LOGIN, true, null);
        logger.info("用户登录成功: " + username);
        
        return user;
    }

    public void logout(String userId) {
        User user = activeSessions.remove(userId);
        if (user != null) {
            logOperation(user, user.getUsername(), OperationType.LOGOUT, true, null);
            logger.info("用户登出: " + user.getUsername());
        }
    }

    public boolean isAuthenticated(String userId) {
        return activeSessions.containsKey(userId);
    }

    public User getActiveUser(String userId) {
        return activeSessions.get(userId);
    }

    public User createUser(String username, String password, UserRole role, NettyServerConfig config) throws Exception {
        if (userDao.existsByUsername(username)) {
            throw new Exception("用户名已存在");
        }

        User user = userDao.createUser(username, password, role);
        quotaDao.createQuota(user.getUserId(), config.getDefaultDiskQuota());
        
        logOperation(user, username, OperationType.CREATE_USER, true, "新用户创建");
        logger.info("用户创建成功: " + username);
        
        return user;
    }

    public List<User> getAllUsers() throws SQLException {
        return userDao.findAll();
    }

    public boolean deleteUser(String userId) throws SQLException {
        return userDao.delete(userId);
    }

    public Optional<User> getUserById(String userId) throws SQLException {
        return userDao.findById(userId);
    }

    private void logOperation(User user, String username, OperationType type, 
                               boolean success, String errorMsg) {
        try {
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
            logDao.createLog(log);
        } catch (SQLException e) {
            logger.error("记录操作日志失败", e);
        }
    }
}
