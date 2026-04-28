package com.distributed.server.service;

import com.distributed.common.model.FileMetadata;
import com.distributed.common.model.FileSummary;
import com.distributed.common.util.TextSummarizer;
import com.distributed.server.manager.TransactionTemplate;
import com.distributed.server.storage.dao.FileSummaryDao;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.IOException;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class AISummaryService {
    private static final Logger logger = LogManager.getLogger(AISummaryService.class);
    
    private final FileSummaryDao summaryDao;
    private final TransactionTemplate transactionTemplate;
    private final FileService fileService;
    private final Map<String, List<FileSummary>> semanticIndex = new ConcurrentHashMap<>();

    public AISummaryService(FileSummaryDao summaryDao, TransactionTemplate transactionTemplate, 
                            FileService fileService) {
        this.summaryDao = summaryDao;
        this.transactionTemplate = transactionTemplate;
        this.fileService = fileService;
    }

    public FileSummary generateSummary(String fileId, File file) throws Exception {
        if (file == null || !file.exists()) {
            throw new Exception("文件不存在");
        }

        String fileName = file.getName();
        String fileType = getFileType(fileName);
        
        if (!isSupportedType(fileType)) {
            throw new Exception("不支持的文件类型: " + fileType);
        }

        String text;
        try {
            text = TextSummarizer.extractText(file);
        } catch (IOException e) {
            throw new Exception("读取文件内容失败: " + e.getMessage());
        }

        FileSummary summary = new FileSummary(fileId, fileName);
        
        summary.setKeywords(TextSummarizer.extractKeywords(text));
        summary.setTfidfScores(TextSummarizer.calculateTFIDF(text));
        summary.setSummary(TextSummarizer.generateSummary(text));
        summary.setWordCount(text.split("\\s+").length);
        summary.setCategory(determineCategory(fileType, summary.getKeywords()));

        Optional<FileSummary> existing = summaryDao.findByFileId(fileId);
        if (existing.isPresent()) {
            summaryDao.updateSummary(summary);
        } else {
            summaryDao.createSummary(summary);
        }

        updateSemanticIndex(summary);

        logger.info("文件摘要生成成功: fileId=" + fileId + ", fileName=" + fileName);
        
        return summary;
    }

    public FileSummary getSummary(String fileId) {
        return summaryDao.findByFileId(fileId).orElse(null);
    }

    public List<FileSummary> semanticSearch(String query) throws SQLException {
        List<String> queryKeywords = TextSummarizer.extractKeywords(query);
        
        if (queryKeywords.isEmpty()) {
            return new ArrayList<>();
        }

        List<FileSummary> allSummaries = summaryDao.searchByKeywords(queryKeywords.get(0));
        
        Map<String, Double> queryTfidf = new HashMap<>();
        for (String kw : queryKeywords) {
            queryTfidf.put(kw, 1.0 / queryKeywords.size());
        }

        List<Map.Entry<FileSummary, Double>> scoredResults = new ArrayList<>();
        
        for (FileSummary summary : allSummaries) {
            double similarity;
            if (summary.getTfidfScores() != null && !summary.getTfidfScores().isEmpty()) {
                similarity = TextSummarizer.calculateSimilarityWithWeights(
                    queryTfidf, summary.getTfidfScores());
            } else {
                similarity = TextSummarizer.calculateSimilarity(query, summary.getSummary());
            }
            
            if (similarity > 0.1) {
                scoredResults.add(new AbstractMap.SimpleEntry<>(summary, similarity));
            }
        }

        scoredResults.sort((e1, e2) -> e2.getValue().compareTo(e1.getValue()));

        List<FileSummary> results = new ArrayList<>();
        for (int i = 0; i < Math.min(10, scoredResults.size()); i++) {
            results.add(scoredResults.get(i).getKey());
        }

        return results;
    }

    public List<FileSummary> searchByKeywords(List<String> keywords) throws SQLException {
        if (keywords == null || keywords.isEmpty()) {
            return new ArrayList<>();
        }

        Set<FileSummary> resultSet = new HashSet<>();
        
        for (String keyword : keywords) {
            List<FileSummary> summaries = summaryDao.searchByKeywords(keyword);
            resultSet.addAll(summaries);
        }

        return new ArrayList<>(resultSet);
    }

    public boolean deleteSummary(String fileId) throws SQLException {
        return summaryDao.deleteByFileId(fileId);
    }

    private boolean isSupportedType(String fileType) {
        Set<String> supported = new HashSet<>(Arrays.asList(
            "txt", "csv", "json", "xml", "md", "html", "htm",
            "log", "ini", "cfg", "yaml", "yml", "properties"
        ));
        return supported.contains(fileType.toLowerCase());
    }

    private String getFileType(String fileName) {
        int dotIndex = fileName.lastIndexOf('.');
        if (dotIndex > 0 && dotIndex < fileName.length() - 1) {
            return fileName.substring(dotIndex + 1).toLowerCase();
        }
        return "";
    }

    private String determineCategory(String fileType, List<String> keywords) {
        Map<String, List<String>> categoryKeywords = new HashMap<>();
        categoryKeywords.put("技术文档", Arrays.asList(
            "代码", "程序", "函数", "类", "方法", "接口", "api", "sdk",
            "代码", "算法", "数据结构", "数据库", "服务器", "客户端"
        ));
        categoryKeywords.put("商业文档", Arrays.asList(
            "合同", "协议", "报告", "分析", "计划", "预算", "财务",
            "销售", "市场", "客户", "项目", "管理", "投资"
        ));
        categoryKeywords.put("学习资料", Arrays.asList(
            "学习", "教程", "指南", "笔记", "课程", "考试", "论文",
            "研究", "知识", "理论", "实践", "案例", "示例"
        ));
        categoryKeywords.put("配置文件", Arrays.asList(
            "配置", "设置", "参数", "选项", "环境", "变量", "属性"
        ));

        if (keywords == null || keywords.isEmpty()) {
            return "未分类";
        }

        Map<String, Integer> categoryScores = new HashMap<>();
        
        for (String keyword : keywords) {
            String lowerKw = keyword.toLowerCase();
            for (Map.Entry<String, List<String>> entry : categoryKeywords.entrySet()) {
                for (String catKw : entry.getValue()) {
                    if (lowerKw.contains(catKw) || catKw.contains(lowerKw)) {
                        categoryScores.put(entry.getKey(), 
                            categoryScores.getOrDefault(entry.getKey(), 0) + 1);
                    }
                }
            }
        }

        if (categoryScores.isEmpty()) {
            return "未分类";
        }

        return categoryScores.entrySet().stream()
            .max(Map.Entry.comparingByValue())
            .map(Map.Entry::getKey)
            .orElse("未分类");
    }

    private void updateSemanticIndex(FileSummary summary) {
        if (summary.getKeywords() != null) {
            for (String keyword : summary.getKeywords()) {
                semanticIndex.computeIfAbsent(keyword, k -> new ArrayList<>()).add(summary);
            }
        }
    }
}
