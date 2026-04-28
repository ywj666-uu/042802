package com.distributed.server.service;

import com.distributed.common.model.DiskQuota;
import com.distributed.common.model.DiskUsageHistory;
import com.distributed.common.model.QuotaPrediction;
import com.distributed.server.storage.dao.DiskQuotaDao;
import com.distributed.server.storage.dao.DiskUsageHistoryDao;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.*;

public class QuotaPredictionService {
    private static final Logger logger = LogManager.getLogger(QuotaPredictionService.class);
    
    private final DiskUsageHistoryDao historyDao;
    private final DiskQuotaDao quotaDao;
    private final Map<String, QuotaPrediction> cachedPredictions = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    
    private static final int PREDICTION_HISTORY_DAYS = 30;
    private static final int WARNING_THRESHOLD_PERCENT = 80;
    private static final int CRITICAL_THRESHOLD_PERCENT = 95;
    private static final long MIN_PREDICTION_INTERVAL = 6 * 60 * 60 * 1000;

    public QuotaPredictionService(DiskUsageHistoryDao historyDao, DiskQuotaDao quotaDao) {
        this.historyDao = historyDao;
        this.quotaDao = quotaDao;
        startPeriodicPrediction();
    }

    private void startPeriodicPrediction() {
        scheduler.scheduleAtFixedRate(this::updateAllPredictions, 
            0, 6, TimeUnit.HOURS);
    }

    public void updateAllPredictions() {
        logger.info("开始批量更新配额预测...");
    }

    public QuotaPrediction predictUsage(String userId) throws SQLException {
        List<DiskUsageHistory> history = historyDao.getDailyHistory(userId, PREDICTION_HISTORY_DAYS);
        
        if (history.isEmpty()) {
            return createEmptyPrediction(userId);
        }
        
        QuotaPrediction prediction = analyzeAndPredict(userId, history);
        cachedPredictions.put(userId, prediction);
        
        return prediction;
    }

    private QuotaPrediction analyzeAndPredict(String userId, List<DiskUsageHistory> history) throws SQLException {
        QuotaPrediction prediction = new QuotaPrediction();
        prediction.setUserId(userId);
        
        Optional<DiskQuota> quotaOpt = quotaDao.findByUserId(userId);
        if (quotaOpt.isPresent()) {
            DiskQuota quota = quotaOpt.get();
            prediction.setCurrentQuota(quota.getTotalQuota());
            prediction.setCurrentUsedSpace(quota.getUsedSpace());
        } else {
            prediction.setCurrentQuota(10 * 1024 * 1024 * 1024L);
            if (!history.isEmpty()) {
                prediction.setCurrentUsedSpace(history.get(history.size() - 1).getUsedSpace());
            } else {
                prediction.setCurrentUsedSpace(0);
            }
        }
        
        List<Long> dailyGrowths = calculateDailyGrowths(history);
        
        if (dailyGrowths.isEmpty()) {
            prediction.setPredictedDailyGrowth(0);
            prediction.setPredictedWeeklyGrowth(0);
            prediction.setPredictedMonthlyGrowth(0);
            prediction.setUsageTrend(0);
            prediction.setVolatility(0);
            prediction.setDaysUntilQuotaExceeded(Integer.MAX_VALUE);
            prediction.setRiskLevel("LOW");
            prediction.setConfidenceLevel(0.5);
            prediction.setRecommendedAction("数据不足，无法进行有效预测");
            return prediction;
        }
        
        double avgDailyGrowth = dailyGrowths.stream()
            .mapToLong(Long::longValue)
            .average()
            .orElse(0);
        
        prediction.setPredictedDailyGrowth((long) avgDailyGrowth);
        prediction.setPredictedWeeklyGrowth((long) (avgDailyGrowth * 7));
        prediction.setPredictedMonthlyGrowth((long) (avgDailyGrowth * 30));
        
        double trend = calculateTrend(dailyGrowths);
        prediction.setUsageTrend(trend);
        
        double volatility = calculateVolatility(dailyGrowths);
        prediction.setVolatility(volatility);
        
        calculateQuotaExceededPrediction(prediction);
        
        determineRiskLevel(prediction);
        
        generateRecommendations(prediction);
        
        double confidence = calculateConfidence(history, dailyGrowths);
        prediction.setConfidenceLevel(confidence);
        
        prediction.setNextReviewTimestamp(System.currentTimeMillis() + MIN_PREDICTION_INTERVAL);
        
        return prediction;
    }

    private List<Long> calculateDailyGrowths(List<DiskUsageHistory> history) {
        if (history.size() < 2) {
            return new ArrayList<>();
        }
        
        List<Long> growths = new ArrayList<>();
        Map<Long, List<DiskUsageHistory>> dailyRecords = new TreeMap<>();
        
        for (DiskUsageHistory record : history) {
            long dayStart = getDayStart(record.getTimestamp());
            dailyRecords.computeIfAbsent(dayStart, k -> new ArrayList<>()).add(record);
        }
        
        List<Long> sortedDays = new ArrayList<>(dailyRecords.keySet());
        Collections.sort(sortedDays);
        
        for (int i = 1; i < sortedDays.size(); i++) {
            List<DiskUsageHistory> prevDayRecords = dailyRecords.get(sortedDays.get(i - 1));
            List<DiskUsageHistory> currDayRecords = dailyRecords.get(sortedDays.get(i));
            
            if (!prevDayRecords.isEmpty() && !currDayRecords.isEmpty()) {
                long prevUsed = prevDayRecords.get(prevDayRecords.size() - 1).getUsedSpace();
                long currUsed = currDayRecords.get(currDayRecords.size() - 1).getUsedSpace();
                long growth = currUsed - prevUsed;
                if (growth > 0) {
                    growths.add(growth);
                }
            }
        }
        
        return growths;
    }

    private long getDayStart(long timestamp) {
        Calendar cal = Calendar.getInstance();
        cal.setTimeInMillis(timestamp);
        cal.set(Calendar.HOUR_OF_DAY, 0);
        cal.set(Calendar.MINUTE, 0);
        cal.set(Calendar.SECOND, 0);
        cal.set(Calendar.MILLISECOND, 0);
        return cal.getTimeInMillis();
    }

    private double calculateTrend(List<Long> dailyGrowths) {
        if (dailyGrowths.size() < 2) {
            return 0;
        }
        
        int n = dailyGrowths.size();
        double sumX = 0, sumY = 0, sumXY = 0, sumX2 = 0;
        
        for (int i = 0; i < n; i++) {
            sumX += i;
            sumY += dailyGrowths.get(i);
            sumXY += i * dailyGrowths.get(i);
            sumX2 += i * i;
        }
        
        double slope = (n * sumXY - sumX * sumY) / (n * sumX2 - sumX * sumX);
        
        return slope;
    }

    private double calculateVolatility(List<Long> dailyGrowths) {
        if (dailyGrowths.size() < 2) {
            return 0;
        }
        
        double mean = dailyGrowths.stream()
            .mapToLong(Long::longValue)
            .average()
            .orElse(0);
        
        double sumSquaredDiff = dailyGrowths.stream()
            .mapToDouble(g -> Math.pow(g - mean, 2))
            .sum();
        
        double variance = sumSquaredDiff / dailyGrowths.size();
        
        return Math.sqrt(variance);
    }

    private void calculateQuotaExceededPrediction(QuotaPrediction prediction) {
        long currentUsed = prediction.getCurrentUsedSpace();
        long quota = prediction.getCurrentQuota();
        long dailyGrowth = prediction.getPredictedDailyGrowth();
        double trend = prediction.getUsageTrend();
        
        if (quota <= 0) {
            prediction.setDaysUntilQuotaExceeded(Integer.MAX_VALUE);
            prediction.setPredictedExceededAmount(0);
            return;
        }
        
        if (currentUsed >= quota) {
            prediction.setDaysUntilQuotaExceeded(0);
            prediction.setPredictedExceededAmount(currentUsed - quota);
            return;
        }
        
        long remaining = quota - currentUsed;
        
        if (dailyGrowth <= 0) {
            prediction.setDaysUntilQuotaExceeded(Integer.MAX_VALUE);
            prediction.setPredictedExceededAmount(0);
            return;
        }
        
        int days = (int) Math.ceil((double) remaining / dailyGrowth);
        
        if (trend > 0) {
            days = (int) Math.max(1, days * (1 - trend / 100));
        }
        
        prediction.setDaysUntilQuotaExceeded(days);
        
        long excessAt30Days = currentUsed + (dailyGrowth * 30L) - quota;
        prediction.setPredictedExceededAmount(Math.max(0, excessAt30Days));
    }

    private void determineRiskLevel(QuotaPrediction prediction) {
        double usagePercent = prediction.getCurrentUsagePercentage();
        int daysUntilExceed = prediction.getDaysUntilQuotaExceeded();
        
        if (usagePercent >= CRITICAL_THRESHOLD_PERCENT || daysUntilExceed <= 3) {
            prediction.setRiskLevel("CRITICAL");
        } else if (usagePercent >= WARNING_THRESHOLD_PERCENT || daysUntilExceed <= 14) {
            prediction.setRiskLevel("HIGH");
        } else if (usagePercent >= 60 || daysUntilExceed <= 30) {
            prediction.setRiskLevel("MEDIUM");
        } else {
            prediction.setRiskLevel("LOW");
        }
    }

    private void generateRecommendations(QuotaPrediction prediction) {
        String riskLevel = prediction.getRiskLevel();
        int daysUntilExceed = prediction.getDaysUntilQuotaExceeded();
        long recommendedAdjustment = 0;
        String action = "";
        
        switch (riskLevel) {
            case "CRITICAL":
                action = "立即清理文件或联系管理员扩容";
                recommendedAdjustment = prediction.getPredictedMonthlyGrowth() * 2;
                break;
            case "HIGH":
                action = "建议在 " + daysUntilExceed + " 天内清理文件或申请扩容";
                recommendedAdjustment = prediction.getPredictedMonthlyGrowth();
                break;
            case "MEDIUM":
                action = "关注磁盘使用趋势，定期清理不需要的文件";
                recommendedAdjustment = 0;
                break;
            default:
                action = "磁盘使用健康，继续保持良好的文件管理习惯";
                recommendedAdjustment = 0;
        }
        
        prediction.setRecommendedAction(action);
        prediction.setRecommendedQuotaAdjustment(recommendedAdjustment);
    }

    private double calculateConfidence(List<DiskUsageHistory> history, List<Long> dailyGrowths) {
        int dataPoints = dailyGrowths.size();
        
        if (dataPoints < 3) {
            return 0.3;
        } else if (dataPoints < 7) {
            return 0.5;
        } else if (dataPoints < 14) {
            return 0.7;
        } else {
            return 0.9;
        }
    }

    private QuotaPrediction createEmptyPrediction(String userId) throws SQLException {
        QuotaPrediction prediction = new QuotaPrediction();
        prediction.setUserId(userId);
        
        Optional<DiskQuota> quotaOpt = quotaDao.findByUserId(userId);
        if (quotaOpt.isPresent()) {
            DiskQuota quota = quotaOpt.get();
            prediction.setCurrentQuota(quota.getTotalQuota());
            prediction.setCurrentUsedSpace(quota.getUsedSpace());
        } else {
            prediction.setCurrentQuota(10 * 1024 * 1024 * 1024L);
            prediction.setCurrentUsedSpace(0);
        }
        
        prediction.setPredictedDailyGrowth(0);
        prediction.setPredictedWeeklyGrowth(0);
        prediction.setPredictedMonthlyGrowth(0);
        prediction.setUsageTrend(0);
        prediction.setVolatility(0);
        prediction.setDaysUntilQuotaExceeded(Integer.MAX_VALUE);
        prediction.setRiskLevel("LOW");
        prediction.setConfidenceLevel(0.3);
        prediction.setRecommendedAction("数据不足，无法进行有效预测，请上传更多文件以建立使用模式");
        prediction.setNextReviewTimestamp(System.currentTimeMillis() + MIN_PREDICTION_INTERVAL);
        
        return prediction;
    }

    public boolean needsWarning(String userId) throws SQLException {
        QuotaPrediction prediction = predictUsage(userId);
        return prediction.needsImmediateAttention();
    }

    public String getWarningMessage(String userId) throws SQLException {
        QuotaPrediction prediction = predictUsage(userId);
        
        StringBuilder message = new StringBuilder();
        message.append("【磁盘配额预警】\n");
        message.append("当前使用率: ").append(String.format("%.1f", prediction.getCurrentUsagePercentage())).append("%\n");
        message.append("风险等级: ").append(prediction.getRiskLevel()).append("\n");
        message.append("预计 ").append(prediction.getDaysUntilQuotaExceeded() == Integer.MAX_VALUE ? 
            "不会" : prediction.getDaysUntilQuotaExceeded() + "天后").append("超出配额\n");
        message.append("建议: ").append(prediction.getRecommendedAction());
        
        return message.toString();
    }

    public void recordUsageChange(String userId, long usedSpace, long quotaLimit, 
                                   String operationType, long changeAmount,
                                   String fileId, String fileName) throws SQLException {
        DiskUsageHistory history = new DiskUsageHistory();
        history.setUserId(userId);
        history.setUsedSpace(usedSpace);
        history.setQuotaLimit(quotaLimit);
        history.setOperationType(operationType);
        history.setChangeAmount(changeAmount);
        history.setFileId(fileId);
        history.setFileName(fileName);
        
        historyDao.recordUsage(history);
        
        logger.debug("磁盘使用变化已记录: userId=" + userId + 
            ", operation=" + operationType + 
            ", change=" + changeAmount);
    }

    public void shutdown() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("配额预测服务已关闭");
    }
}
