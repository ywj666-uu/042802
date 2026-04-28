package com.distributed.server.service;

import com.distributed.common.model.OperationLog;
import com.distributed.common.model.User;
import com.distributed.server.storage.dao.OperationLogDao;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.SQLException;
import java.util.List;

public class LogService {
    private static final Logger logger = LogManager.getLogger(LogService.class);
    
    private final OperationLogDao logDao;

    public LogService(OperationLogDao logDao) {
        this.logDao = logDao;
    }

    public List<OperationLog> getUserLogs(String userId) throws SQLException {
        return logDao.findByUserId(userId);
    }

    public List<OperationLog> getAllLogs(User operator) throws Exception {
        if (!operator.isAdmin()) {
            throw new Exception("只有管理员可以查看所有日志");
        }
        return logDao.findAll(1000);
    }

    public List<OperationLog> filterLogs(User operator, String userId, 
                                          String operationType, Boolean success) throws Exception {
        if (!operator.isAdmin() && userId != null && !userId.equals(operator.getUserId())) {
            throw new Exception("只有管理员可以查看其他用户的日志");
        }
        
        if (!operator.isAdmin()) {
            userId = operator.getUserId();
        }
        
        return logDao.filterLogs(userId, operationType, success);
    }

    public void logOperation(OperationLog log) {
        try {
            logDao.createLog(log);
        } catch (SQLException e) {
            logger.error("记录操作日志失败", e);
        }
    }
}
