package com.distributed.server.manager;

import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.SQLException;

public class TransactionTemplate {
    private static final Logger logger = LogManager.getLogger(TransactionTemplate.class);
    
    private final DataSourceManager dataSourceManager;

    public TransactionTemplate(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
    }

    public <T> T execute(TransactionCallback<T> callback) throws Exception {
        T result;
        try {
            dataSourceManager.beginTransaction();
            logger.debug("事务已开始");
            
            result = callback.execute();
            
            dataSourceManager.commit();
            logger.debug("事务已提交");
            
            return result;
            
        } catch (Exception e) {
            logger.error("事务执行失败，正在回滚: " + e.getMessage(), e);
            try {
                dataSourceManager.rollback();
                logger.debug("事务已回滚");
            } catch (Exception rollbackEx) {
                logger.error("回滚失败: " + rollbackEx.getMessage(), rollbackEx);
            }
            throw e;
        }
    }

    public <T> T executeWithRetry(TransactionCallback<T> callback, int maxRetries) throws Exception {
        Exception lastException = null;
        
        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                return execute(callback);
            } catch (Exception e) {
                lastException = e;
                if (isRecoverable(e) && attempt < maxRetries) {
                    logger.warn("事务执行失败，重试中 (第 " + attempt + "/" + maxRetries + " 次): " + e.getMessage());
                    Thread.sleep(100 * attempt);
                } else {
                    throw e;
                }
            }
        }
        
        throw lastException;
    }

    private boolean isRecoverable(Exception e) {
        if (e instanceof SQLException) {
            String sqlState = ((SQLException) e).getSQLState();
            if (sqlState != null) {
                return sqlState.startsWith("08") || 
                       sqlState.startsWith("57") ||
                       sqlState.equals("HY000");
            }
        }
        return false;
    }
}
