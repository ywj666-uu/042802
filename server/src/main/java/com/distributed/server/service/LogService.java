package com.distributed.server.service;

import com.distributed.common.model.OperationLog;
import com.distributed.common.model.User;
import com.distributed.server.storage.DataStorageManager;

import java.util.List;

public class LogService {
    private final DataStorageManager storageManager;

    public LogService(DataStorageManager storageManager) {
        this.storageManager = storageManager;
    }

    public List<OperationLog> getUserLogs(String userId) {
        return storageManager.getOperationLogsByUser(userId);
    }

    public List<OperationLog> getAllLogs(User operator) throws Exception {
        if (!operator.isAdmin()) {
            throw new Exception("只有管理员可以查看所有日志");
        }
        return storageManager.getAllOperationLogs();
    }

    public List<OperationLog> filterLogs(User operator, String userId, String operationType, Boolean success) throws Exception {
        List<OperationLog> logs;
        
        if (operator.isAdmin()) {
            logs = storageManager.getAllOperationLogs();
        } else {
            logs = storageManager.getOperationLogsByUser(operator.getUserId());
        }

        java.util.List<OperationLog> filteredLogs = new java.util.ArrayList<>(logs);

        if (userId != null && !userId.isEmpty()) {
            filteredLogs.removeIf(log -> !log.getUserId().equals(userId));
        }

        if (operationType != null && !operationType.isEmpty()) {
            try {
                com.distributed.common.model.OperationType type = com.distributed.common.model.OperationType.valueOf(operationType);
                filteredLogs.removeIf(log -> log.getOperationType() != type);
            } catch (IllegalArgumentException e) {
            }
        }

        if (success != null) {
            filteredLogs.removeIf(log -> log.isSuccess() != success);
        }

        return filteredLogs;
    }
}
