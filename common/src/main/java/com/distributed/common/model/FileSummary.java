package com.distributed.common.model;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

public class FileSummary implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String fileId;
    private String fileName;
    private String summary;
    private List<String> keywords;
    private Map<String, Double> tfidfScores;
    private String category;
    private long wordCount;
    private long createTime;
    private long updateTime;

    public FileSummary() {
        this.createTime = System.currentTimeMillis();
    }

    public FileSummary(String fileId, String fileName) {
        this.fileId = fileId;
        this.fileName = fileName;
        this.createTime = System.currentTimeMillis();
    }

    public String getFileId() {
        return fileId;
    }

    public void setFileId(String fileId) {
        this.fileId = fileId;
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public String getSummary() {
        return summary;
    }

    public void setSummary(String summary) {
        this.summary = summary;
        this.updateTime = System.currentTimeMillis();
    }

    public List<String> getKeywords() {
        return keywords;
    }

    public void setKeywords(List<String> keywords) {
        this.keywords = keywords;
        this.updateTime = System.currentTimeMillis();
    }

    public Map<String, Double> getTfidfScores() {
        return tfidfScores;
    }

    public void setTfidfScores(Map<String, Double> tfidfScores) {
        this.tfidfScores = tfidfScores;
        this.updateTime = System.currentTimeMillis();
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public long getWordCount() {
        return wordCount;
    }

    public void setWordCount(long wordCount) {
        this.wordCount = wordCount;
    }

    public long getCreateTime() {
        return createTime;
    }

    public void setCreateTime(long createTime) {
        this.createTime = createTime;
    }

    public long getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(long updateTime) {
        this.updateTime = updateTime;
    }

    @Override
    public String toString() {
        return "FileSummary{" +
                "fileId='" + fileId + '\'' +
                ", fileName='" + fileName + '\'' +
                ", summary='" + (summary != null ? summary.substring(0, Math.min(50, summary.length())) : "null") + '\'' +
                ", keywords=" + keywords +
                ", category='" + category + '\'' +
                '}';
    }
}
