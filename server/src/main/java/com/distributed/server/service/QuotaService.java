package com.distributed.server.service;

import com.distributed.common.model.DiskQuota;
import com.distributed.common.model.OperationLog;
import com.distributed.common.model.OperationType;
import com.distributed.common.model.User;
import com.distributed.server.storage.DataStorageManager;

import java.util.List;

public class QuotaService {
    private final DataStorageManager storageManager;

    public QuotaService(DataStorageManager storageManager) {
        this.storageManager = storageManager;
    }

    public DiskQuota getUserQuota(String userId) {
        return storageManager.getDiskQuota(userId);
    }

    public DiskQuota modifyQuota(String userId, long newQuota, User operator) throws Exception {
        if (!operator.isAdmin()) {
            throw new Exception("只有管理员可以修改磁盘配额");
        }

        User targetUser = storageManager.getUserById(userId);
        if (targetUser == null) {
            throw new Exception("目标用户不存在");
        }

        DiskQuota quota = storageManager.getDiskQuota(userId);
        if (quota == null) {
            storageManager.createDiskQuota(userId, newQuota);
            quota = storageManager.getDiskQuota(userId);
        } else {
            quota.setTotalQuota(newQuota);
        }

        logOperation(operator, userId, targetUser.getUsername(), newQuota, true, null);
        
        return quota;
    }

    public long getUserUsedSpace(String userId) {
        DiskQuota quota = storageManager.getDiskQuota(userId);
        return quota != null ? quota.getUsedSpace() : 0;
    }

    public boolean hasEnoughSpace(String userId, long requiredSpace) {
        return storageManager.hasEnoughSpace(userId, requiredSpace);
    }

    public List<DiskQuota> getAllQuotas(User operator) throws Exception {
        if (!operator.isAdmin()) {
            throw new Exception("只有管理员可以查看所有配额");
        }

        List<User> users = storageManager.getAllUsers();
        List<DiskQuota> quotas = new java.util.ArrayList<>();
        for (User user : users) {
            DiskQuota quota = storageManager.getDiskQuota(user.getUserId());
            if (quota != null) {
                quotas.add(quota);
            }
        }
        return quotas;
    }

    private void logOperation(User operator, String targetUserId, String targetUsername, long newQuota, boolean success, String errorMsg) {
        OperationLog log = new OperationLog();
        log.setUserId(operator.getUserId());
        log.setUsername(operator.getUsername());
        log.setOperationType(OperationType.MODIFY_QUOTA);
        log.setSuccess(success);
        log.setErrorMessage(errorMsg);
        log.setDescription("修改配额: " + targetUsername + " -> " + formatQuota(newQuota));
        storageManager.addOperationLog(log);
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
