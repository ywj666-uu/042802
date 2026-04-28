package com.distributed.server.storage.dao;

import com.distributed.common.model.Block;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.storage.DataSourceManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.*;

public class BlockchainDao {
    private static final Logger logger = LogManager.getLogger(BlockchainDao.class);
    
    private final DataSourceManager dataSourceManager;

    public BlockchainDao(DataSourceManager dataSourceManager) {
        this.dataSourceManager = dataSourceManager;
        createTables();
    }

    private void createTables() {
        String createBlocksTable = """
            CREATE TABLE IF NOT EXISTS blocks (
                block_id TEXT PRIMARY KEY,
                block_index INTEGER NOT NULL,
                previous_hash TEXT NOT NULL,
                hash TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                nonce INTEGER DEFAULT 0,
                merkle_root TEXT,
                operation_type TEXT,
                operator_id TEXT,
                create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """;
        
        String createTransactionsTable = """
            CREATE TABLE IF NOT EXISTS block_transactions (
                tx_id TEXT PRIMARY KEY,
                block_id TEXT NOT NULL,
                file_id TEXT,
                file_name TEXT,
                operation_type TEXT,
                operator_id TEXT,
                file_size INTEGER DEFAULT 0,
                metadata_hash TEXT,
                content_hash TEXT,
                previous_hash TEXT,
                tx_hash TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (block_id) REFERENCES blocks(block_id) ON DELETE CASCADE
            )
            """;
        
        String createFileHistoryTable = """
            CREATE TABLE IF NOT EXISTS file_history (
                history_id TEXT PRIMARY KEY,
                file_id TEXT NOT NULL,
                block_id TEXT NOT NULL,
                tx_id TEXT NOT NULL,
                operation_type TEXT NOT NULL,
                operator_id TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (file_id) REFERENCES files(file_id) ON DELETE CASCADE,
                FOREIGN KEY (block_id) REFERENCES blocks(block_id) ON DELETE CASCADE
            )
            """;
        
        String createIndex1 = "CREATE INDEX IF NOT EXISTS idx_blocks_index ON blocks(block_index)";
        String createIndex2 = "CREATE INDEX IF NOT EXISTS idx_transactions_block ON block_transactions(block_id)";
        String createIndex3 = "CREATE INDEX IF NOT EXISTS idx_transactions_file ON block_transactions(file_id)";
        String createIndex4 = "CREATE INDEX IF NOT EXISTS idx_file_history_file ON file_history(file_id)";
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement()) {
            
            stmt.execute(createBlocksTable);
            stmt.execute(createTransactionsTable);
            stmt.execute(createFileHistoryTable);
            stmt.execute(createIndex1);
            stmt.execute(createIndex2);
            stmt.execute(createIndex3);
            stmt.execute(createIndex4);
            
            logger.debug("区块链表初始化成功");
            
        } catch (SQLException e) {
            logger.error("创建区块链表失败", e);
        }
    }

    public String getLastBlockHash() throws SQLException {
        String sql = "SELECT hash FROM blocks ORDER BY block_index DESC LIMIT 1";
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            
            if (rs.next()) {
                return rs.getString("hash");
            }
            return "0".repeat(64);
            
        } catch (SQLException e) {
            logger.error("获取最后区块哈希失败", e);
            return "0".repeat(64);
        }
    }

    public int getLastBlockIndex() throws SQLException {
        String sql = "SELECT block_index FROM blocks ORDER BY block_index DESC LIMIT 1";
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            
            if (rs.next()) {
                return rs.getInt("block_index");
            }
            return -1;
            
        } catch (SQLException e) {
            logger.error("获取最后区块索引失败", e);
            return -1;
        }
    }

    public void saveBlock(Block block) throws SQLException {
        String blockId = "BLK_" + IdGenerator.generateId();
        
        String insertBlockSql = """
            INSERT INTO blocks (block_id, block_index, previous_hash, hash, 
                timestamp, nonce, merkle_root, operation_type, operator_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;
        
        String insertTxSql = """
            INSERT INTO block_transactions (tx_id, block_id, file_id, file_name, 
                operation_type, operator_id, file_size, metadata_hash, content_hash, 
                previous_hash, tx_hash, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;
        
        String insertHistorySql = """
            INSERT INTO file_history (history_id, file_id, block_id, tx_id, 
                operation_type, operator_id, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement blockStmt = conn.prepareStatement(insertBlockSql);
             PreparedStatement txStmt = conn.prepareStatement(insertTxSql);
             PreparedStatement historyStmt = conn.prepareStatement(insertHistorySql)) {
            
            conn.setAutoCommit(false);
            
            try {
                blockStmt.setString(1, blockId);
                blockStmt.setInt(2, block.getIndex());
                blockStmt.setString(3, block.getPreviousHash());
                blockStmt.setString(4, block.getHash());
                blockStmt.setLong(5, block.getTimestamp());
                blockStmt.setInt(6, block.getNonce());
                blockStmt.setString(7, block.getMerkleRoot());
                blockStmt.setString(8, block.getOperationType());
                blockStmt.setString(9, block.getOperatorId());
                blockStmt.executeUpdate();
                
                if (block.getTransactions() != null) {
                    for (Block.Transaction tx : block.getTransactions()) {
                        String txId = "TX_" + IdGenerator.generateId();
                        
                        txStmt.setString(1, txId);
                        txStmt.setString(2, blockId);
                        txStmt.setString(3, tx.getFileId());
                        txStmt.setString(4, tx.getFileName());
                        txStmt.setString(5, tx.getOperationType());
                        txStmt.setString(6, tx.getOperatorId());
                        txStmt.setLong(7, tx.getFileSize());
                        txStmt.setString(8, tx.getMetadataHash());
                        txStmt.setString(9, tx.getContentHash());
                        txStmt.setString(10, tx.getPreviousHash());
                        txStmt.setString(11, tx.calculateHash());
                        txStmt.setLong(12, tx.getTimestamp());
                        txStmt.executeUpdate();
                        
                        if (tx.getFileId() != null) {
                            String historyId = "HIS_" + IdGenerator.generateId();
                            historyStmt.setString(1, historyId);
                            historyStmt.setString(2, tx.getFileId());
                            historyStmt.setString(3, blockId);
                            historyStmt.setString(4, txId);
                            historyStmt.setString(5, tx.getOperationType());
                            historyStmt.setString(6, tx.getOperatorId());
                            historyStmt.setLong(7, tx.getTimestamp());
                            historyStmt.executeUpdate();
                        }
                    }
                }
                
                conn.commit();
                logger.info("区块保存成功: index=" + block.getIndex() + ", hash=" + block.getHash());
                
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
            
        } catch (SQLException e) {
            logger.error("保存区块失败", e);
            throw e;
        }
    }

    public List<Block.Transaction> getFileHistory(String fileId) throws SQLException {
        List<Block.Transaction> history = new ArrayList<>();
        
        String sql = """
            SELECT bt.* FROM block_transactions bt
            WHERE bt.file_id = ?
            ORDER BY bt.timestamp DESC
            """;
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setString(1, fileId);
            ResultSet rs = stmt.executeQuery();
            
            while (rs.next()) {
                Block.Transaction tx = new Block.Transaction();
                tx.setTransactionId(rs.getString("tx_id"));
                tx.setFileId(rs.getString("file_id"));
                tx.setFileName(rs.getString("file_name"));
                tx.setOperationType(rs.getString("operation_type"));
                tx.setOperatorId(rs.getString("operator_id"));
                tx.setFileSize(rs.getLong("file_size"));
                tx.setMetadataHash(rs.getString("metadata_hash"));
                tx.setContentHash(rs.getString("content_hash"));
                tx.setPreviousHash(rs.getString("previous_hash"));
                tx.setTimestamp(rs.getLong("timestamp"));
                history.add(tx);
            }
            
        } catch (SQLException e) {
            logger.error("获取文件历史失败", e);
            throw e;
        }
        
        return history;
    }

    public Block getBlockByIndex(int index) throws SQLException {
        String sql = "SELECT * FROM blocks WHERE block_index = ?";
        
        try (Connection conn = dataSourceManager.getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            
            stmt.setInt(1, index);
            ResultSet rs = stmt.executeQuery();
            
            if (rs.next()) {
                return mapResultSetToBlock(rs);
            }
            return null;
            
        } catch (SQLException e) {
            logger.error("获取区块失败", e);
            throw e;
        }
    }

    public Block getLastBlock() throws SQLException {
        String sql = "SELECT * FROM blocks ORDER BY block_index DESC LIMIT 1";
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            
            if (rs.next()) {
                return mapResultSetToBlock(rs);
            }
            return null;
            
        } catch (SQLException e) {
            logger.error("获取最后区块失败", e);
            throw e;
        }
    }

    public List<Block> getAllBlocks() throws SQLException {
        List<Block> blocks = new ArrayList<>();
        String sql = "SELECT * FROM blocks ORDER BY block_index ASC";
        
        try (Connection conn = dataSourceManager.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            
            while (rs.next()) {
                blocks.add(mapResultSetToBlock(rs));
            }
            
        } catch (SQLException e) {
            logger.error("获取所有区块失败", e);
            throw e;
        }
        
        return blocks;
    }

    private Block mapResultSetToBlock(ResultSet rs) throws SQLException {
        Block block = new Block();
        block.setIndex(rs.getInt("block_index"));
        block.setPreviousHash(rs.getString("previous_hash"));
        block.setHash(rs.getString("hash"));
        block.setTimestamp(rs.getLong("timestamp"));
        block.setNonce(rs.getInt("nonce"));
        block.setMerkleRoot(rs.getString("merkle_root"));
        block.setOperationType(rs.getString("operation_type"));
        block.setOperatorId(rs.getString("operator_id"));
        return block;
    }

    public boolean verifyChain() throws SQLException {
        List<Block> blocks = getAllBlocks();
        
        for (int i = 1; i < blocks.size(); i++) {
            Block current = blocks.get(i);
            Block previous = blocks.get(i - 1);
            
            if (!current.getPreviousHash().equals(previous.getHash())) {
                logger.error("区块链验证失败: 区块 " + i + " 的前哈希不匹配");
                return false;
            }
            
            current.calculateHash();
            if (!current.getHash().equals(getBlockByIndex(i).getHash())) {
                logger.error("区块链验证失败: 区块 " + i + " 的哈希无效");
                return false;
            }
        }
        
        logger.info("区块链验证通过: 共 " + blocks.size() + " 个区块");
        return true;
    }
}
