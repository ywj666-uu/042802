package com.distributed.server.service;

import com.distributed.common.model.DiskQuota;
import com.distributed.common.model.OperationLog;
import com.distributed.common.model.OperationType;
import com.distributed.common.model.User;
import com.distributed.server.storage.dao.DiskQuotaDao;
import com.distributed.server.storage.dao.OperationLogDao;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.SQLException;
import java.util.List;

public class QuotaService {
    private static final Logger logger = LogManager.getLogger(QuotaService.class);
    
    private final DiskQuotaDao quotaDao;
    private final OperationLogDao logDao;

    public QuotaService(DiskQuotaDao quotaDao, OperationLogDao logDao) {
        this.quotaDao = quotaDao;
        this.logDao = logDao;
    }

    public DiskQuota getUserQuota(String userId) throws SQLException {
        return quotaDao.getOrCreateQuota(userId);
    }

    public long getUserUsedSpace(String userId) throws SQLException {
        return quotaDao.getUserUsedSpace(userId);
    }

    public boolean hasEnoughSpace(String userId, long requiredSpace) throws SQLException {
        return quotaDao.hasEnoughSpace(userId, requiredSpace);
    }

    public void updateUsedSpace(String userId, long delta) throws SQLException {
        quotaDao.updateUsedSpace(userId, delta);
    }

    public DiskQuota modifyQuota(String userId, long newQuota, User operator) throws Exception {
        if (!operator.isAdmin()) {
            throw new Exception("只有管理员可以修改磁盘配额");
        }
        
        quotaDao.updateTotalQuota(userId, newQuota);
        
        logOperation(operator, userId, newQuota, true, null);
        
        logger.info("配额修改成功: userId=" + userId + ", quota=" + newQuota);
        
        return quotaDao.findByUserId(userId).orElse(null);
    }

    public List<DiskQuota> getAllQuotas(User operator) throws Exception {
        if (!operator.isAdmin()) {
            throw new Exception("只有管理员可以查看所有配额");
        }
        
        return quotaDao.findAll();
    }

    private void logOperation(User operator, String targetUserId, long newQuota, 
                                boolean success, String errorMsg) {
        try {
            OperationLog log = new OperationLog();
            log.setUserId(operator.getUserId());
            log.setUsername(operator.getUsername());
            log.setOperationType(OperationType.MODIFY_QUOTA);
            log.setSuccess(success);
            log.setErrorMessage(errorMsg);
            log.setDescription("修改配额: userId=" + targetUserId + ", quota=" + formatQuota(newQuota));
            logDao.createLog(log);
        } catch (SQLException e) {
            logger.error("记录操作日志失败", e);
        }
    }

    private String formatQuota(long size) {
        if (size < 1024) {
            return size + " B";
        } else if (size < 1024 * 1024) {
            return String.format("%.2f KB", size / 1024.0);
        } else if (size < 1024 * 1024 * 1024) {
            return String.format("%.2f MB", size / (1024.0 * 1024.0));
        } else if (size < 1024L * 1024 * 1024 * 1024) {
            return String.format("%.2f GB", size / (1024.0 * 1024.0 * 1024.0));
        } else {
            return String.format("%.2f TB", size / (1024.0 * 1024.0 * 1024.0 * 1024.0));
        }
    }
}
