package com.distributed.common.model;

import java.io.Serializable;

public class QuotaPrediction implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String predictionId;
    private String userId;
    
    private long currentUsedSpace;
    private long currentQuota;
    
    private long predictedDailyGrowth;
    private long predictedWeeklyGrowth;
    private long predictedMonthlyGrowth;
    
    private double usageTrend;
    private double volatility;
    
    private int daysUntilQuotaExceeded;
    private long predictedExceededAmount;
    
    private double confidenceLevel;
    private String riskLevel;
    
    private long predictionTimestamp;
    private long nextReviewTimestamp;
    
    private String recommendedAction;
    private long recommendedQuotaAdjustment;

    public QuotaPrediction() {
        this.predictionTimestamp = System.currentTimeMillis();
    }

    public String getPredictionId() {
        return predictionId;
    }

    public void setPredictionId(String predictionId) {
        this.predictionId = predictionId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public long getCurrentUsedSpace() {
        return currentUsedSpace;
    }

    public void setCurrentUsedSpace(long currentUsedSpace) {
        this.currentUsedSpace = currentUsedSpace;
    }

    public long getCurrentQuota() {
        return currentQuota;
    }

    public void setCurrentQuota(long currentQuota) {
        this.currentQuota = currentQuota;
    }

    public long getPredictedDailyGrowth() {
        return predictedDailyGrowth;
    }

    public void setPredictedDailyGrowth(long predictedDailyGrowth) {
        this.predictedDailyGrowth = predictedDailyGrowth;
    }

    public long getPredictedWeeklyGrowth() {
        return predictedWeeklyGrowth;
    }

    public void setPredictedWeeklyGrowth(long predictedWeeklyGrowth) {
        this.predictedWeeklyGrowth = predictedWeeklyGrowth;
    }

    public long getPredictedMonthlyGrowth() {
        return predictedMonthlyGrowth;
    }

    public void setPredictedMonthlyGrowth(long predictedMonthlyGrowth) {
        this.predictedMonthlyGrowth = predictedMonthlyGrowth;
    }

    public double getUsageTrend() {
        return usageTrend;
    }

    public void setUsageTrend(double usageTrend) {
        this.usageTrend = usageTrend;
    }

    public double getVolatility() {
        return volatility;
    }

    public void setVolatility(double volatility) {
        this.volatility = volatility;
    }

    public int getDaysUntilQuotaExceeded() {
        return daysUntilQuotaExceeded;
    }

    public void setDaysUntilQuotaExceeded(int daysUntilQuotaExceeded) {
        this.daysUntilQuotaExceeded = daysUntilQuotaExceeded;
    }

    public long getPredictedExceededAmount() {
        return predictedExceededAmount;
    }

    public void setPredictedExceededAmount(long predictedExceededAmount) {
        this.predictedExceededAmount = predictedExceededAmount;
    }

    public double getConfidenceLevel() {
        return confidenceLevel;
    }

    public void setConfidenceLevel(double confidenceLevel) {
        this.confidenceLevel = confidenceLevel;
    }

    public String getRiskLevel() {
        return riskLevel;
    }

    public void setRiskLevel(String riskLevel) {
        this.riskLevel = riskLevel;
    }

    public long getPredictionTimestamp() {
        return predictionTimestamp;
    }

    public void setPredictionTimestamp(long predictionTimestamp) {
        this.predictionTimestamp = predictionTimestamp;
    }

    public long getNextReviewTimestamp() {
        return nextReviewTimestamp;
    }

    public void setNextReviewTimestamp(long nextReviewTimestamp) {
        this.nextReviewTimestamp = nextReviewTimestamp;
    }

    public String getRecommendedAction() {
        return recommendedAction;
    }

    public void setRecommendedAction(String recommendedAction) {
        this.recommendedAction = recommendedAction;
    }

    public long getRecommendedQuotaAdjustment() {
        return recommendedQuotaAdjustment;
    }

    public void setRecommendedQuotaAdjustment(long recommendedQuotaAdjustment) {
        this.recommendedQuotaAdjustment = recommendedQuotaAdjustment;
    }

    public double getCurrentUsagePercentage() {
        if (currentQuota <= 0) {
            return 0;
        }
        return (double) currentUsedSpace / currentQuota * 100;
    }

    public boolean needsImmediateAttention() {
        return "HIGH".equals(riskLevel) || daysUntilQuotaExceeded <= 3;
    }
}
