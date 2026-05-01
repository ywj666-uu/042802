package com.distributed.server.storage.dao;

import com.distributed.common.model.FileSummary;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.*;

public class FileSummaryDao {
    private static final Logger logger = LogManager.getLogger(FileSummaryDao.class);
    
    private final DataSourceManager dataSourceManager;

    public FileSummaryDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
        createTable();
    }

    private void createTable() {
        String createTableSql = """
            CREATE TABLE IF NOT EXISTS file_summaries (
                summary_id TEXT PRIMARY KEY,
                file_id TEXT NOT NULL,
                file_name TEXT NOT NULL,
                summary TEXT,
                keywords TEXT,
                tfidf_scores TEXT,
                category TEXT,
                word_count INTEGER DEFAULT 0,
                create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (file_id) REFERENCES files(file_id) ON DELETE CASCADE
            )
            """;
        
        String createIndexSql = """
            CREATE INDEX IF NOT EXISTS idx_file_summaries_file_id ON file_summaries(file_id)
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement()) {
            
            stmt.execute(createTableSql);
            stmt.execute(createIndexSql);
            
            logger.debug("文件摘要表初始化成功");
            
        } catch (SQLException e) {
            logger.error("创建文件摘要表失败", e);
        }
    }

    public Optional<FileSummary> findByFileId(String fileId) {
        String sql = "SELECT * FROM file_summaries WHERE file_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            ResultSet rs = stmt.executeQuery();
            
            if (rs.next()) {
                return Optional.of(mapResultSetToSummary(rs));
            }
            
            return Optional.empty();
            
        } catch (SQLException e) {
            logger.error("查找文件摘要失败: fileId=" + fileId, e);
            return Optional.empty();
        }
    }

    public FileSummary createSummary(FileSummary summary) throws SQLException {
        String sql = """
            INSERT INTO file_summaries (summary_id, file_id, file_name, summary, 
                keywords, tfidf_scores, category, word_count, create_time, update_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """;
        
        String summaryId = summary.getFileId() != null ? 
            "SUM_" + summary.getFileId() : IdGenerator.generateId();
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, summaryId);
            stmt.setString(2, summary.getFileId());
            stmt.setString(3, summary.getFileName());
            stmt.setString(4, summary.getSummary());
            stmt.setString(5, serializeKeywords(summary.getKeywords()));
            stmt.setString(6, serializeTFIDF(summary.getTfidfScores()));
            stmt.setString(7, summary.getCategory());
            stmt.setLong(8, summary.getWordCount());
            
            stmt.executeUpdate();
            
            logger.info("文件摘要创建成功: fileId=" + summary.getFileId());
            
            return summary;
            
        } catch (SQLException e) {
            logger.error("创建文件摘要失败", e);
            throw e;
        }
    }

    public boolean updateSummary(FileSummary summary) throws SQLException {
        String sql = """
            UPDATE file_summaries SET 
                file_name = ?,
                summary = ?,
                keywords = ?,
                tfidf_scores = ?,
                category = ?,
                word_count = ?,
                update_time = CURRENT_TIMESTAMP
            WHERE file_id = ?
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, summary.getFileName());
            stmt.setString(2, summary.getSummary());
            stmt.setString(3, serializeKeywords(summary.getKeywords()));
            stmt.setString(4, serializeTFIDF(summary.getTfidfScores()));
            stmt.setString(5, summary.getCategory());
            stmt.setLong(6, summary.getWordCount());
            stmt.setString(7, summary.getFileId());
            
            int affectedRows = stmt.executeUpdate();
            
            if (affectedRows > 0) {
                logger.info("文件摘要更新成功: fileId=" + summary.getFileId());
            }
            
            return affectedRows > 0;
            
        } catch (SQLException e) {
            logger.error("更新文件摘要失败", e);
            throw e;
        }
    }

    public boolean deleteByFileId(String fileId) throws SQLException {
        String sql = "DELETE FROM file_summaries WHERE file_id = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            int affectedRows = stmt.executeUpdate();
            
            if (affectedRows > 0) {
                logger.info("文件摘要删除成功: fileId=" + fileId);
            }
            
            return affectedRows > 0;
            
        } catch (SQLException e) {
            logger.error("删除文件摘要失败", e);
            throw e;
        }
    }

    public List<FileSummary> searchByKeywords(String keyword) throws SQLException {
        List<FileSummary> results = new ArrayList<>();
        
        String sql = """
            SELECT * FROM file_summaries 
            WHERE keywords LIKE ? OR summary LIKE ? OR file_name LIKE ?
            """;
        
        String likeKeyword = "%" + keyword + "%";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, likeKeyword);
            stmt.setString(2, likeKeyword);
            stmt.setString(3, likeKeyword);
            
            ResultSet rs = stmt.executeQuery();
            
            while (rs.next()) {
                results.add(mapResultSetToSummary(rs));
            }
            
            return results;
            
        } catch (SQLException e) {
            logger.error("搜索文件摘要失败", e);
            throw e;
        }
    }

    private FileSummary mapResultSetToSummary(ResultSet rs) throws SQLException {
        FileSummary summary = new FileSummary();
        summary.setFileId(rs.getString("file_id"));
        summary.setFileName(rs.getString("file_name"));
        summary.setSummary(rs.getString("summary"));
        summary.setKeywords(deserializeKeywords(rs.getString("keywords")));
        summary.setTfidfScores(deserializeTFIDF(rs.getString("tfidf_scores")));
        summary.setCategory(rs.getString("category"));
        summary.setWordCount(rs.getLong("word_count"));
        summary.setCreateTime(rs.getTimestamp("create_time").getTime());
        Timestamp updateTime = rs.getTimestamp("update_time");
        if (updateTime != null) {
            summary.setUpdateTime(updateTime.getTime());
        }
        return summary;
    }

    private String serializeKeywords(List<String> keywords) {
        if (keywords == null || keywords.isEmpty()) {
            return "";
        }
        return String.join(",", keywords);
    }

    private List<String> deserializeKeywords(String keywordsStr) {
        if (keywordsStr == null || keywordsStr.isEmpty()) {
            return new ArrayList<>();
        }
        return Arrays.asList(keywordsStr.split(","));
    }

    private String serializeTFIDF(Map<String, Double> scores) {
        if (scores == null || scores.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, Double> entry : scores.entrySet()) {
            if (sb.length() > 0) {
                sb.append(";");
            }
            sb.append(entry.getKey()).append(":").append(entry.getValue());
        }
        return sb.toString();
    }

    private Map<String, Double> deserializeTFIDF(String scoresStr) {
        Map<String, Double> scores = new HashMap<>();
        if (scoresStr == null || scoresStr.isEmpty()) {
            return scores;
        }
        String[] pairs = scoresStr.split(";");
        for (String pair : pairs) {
            String[] keyValue = pair.split(":");
            if (keyValue.length == 2) {
                try {
                    scores.put(keyValue[0], Double.parseDouble(keyValue[1]));
                } catch (NumberFormatException e) {
                    logger.warn("解析TF-IDF分数失败: " + pair);
                }
            }
        }
        return scores;
    }
}
