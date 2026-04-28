package com.distributed.server.service;

import com.distributed.common.model.Block;
import com.distributed.common.model.FileMetadata;
import com.distributed.common.util.SecurityUtil;
import com.distributed.server.manager.TransactionTemplate;
import com.distributed.server.storage.dao.BlockchainDao;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class BlockchainService {
    private static final Logger logger = LogManager.getLogger(BlockchainService.class);
    
    private final BlockchainDao blockchainDao;
    private final TransactionTemplate transactionTemplate;
    private final Map<String, String> fileLastHash = new ConcurrentHashMap<>();
    
    private static final int DIFFICULTY = 2;
    private static final String PREFIX = "0".repeat(DIFFICULTY);

    public BlockchainService(BlockchainDao blockchainDao, TransactionTemplate transactionTemplate) {
        this.blockchainDao = blockchainDao;
        this.transactionTemplate = transactionTemplate;
        initializeGenesisBlock();
    }

    private void initializeGenesisBlock() {
        try {
            int lastIndex = blockchainDao.getLastBlockIndex();
            if (lastIndex < 0) {
                Block genesisBlock = new Block(0, "0".repeat(64));
                genesisBlock.setNonce(mineBlock(genesisBlock));
                genesisBlock.calculateHash();
                
                blockchainDao.saveBlock(genesisBlock);
                logger.info("创世区块已创建: " + genesisBlock.getHash());
            }
        } catch (SQLException e) {
            logger.error("初始化创世区块失败", e);
        }
    }

    private int mineBlock(Block block) {
        int nonce = 0;
        while (!isValidNonce(block.getIndex(), block.getPreviousHash(), 
                            block.getTimestamp(), nonce, block.getMerkleRoot())) {
            nonce++;
        }
        return nonce;
    }

    private boolean isValidNonce(int index, String previousHash, long timestamp, 
                                  int nonce, String merkleRoot) {
        String hash = Block.calculateHash(index, previousHash, timestamp, nonce, merkleRoot);
        return hash.startsWith(PREFIX);
    }

    public Block recordFileUpload(FileMetadata metadata, File file, String operatorId) {
        try {
            String contentHash = calculateFileHash(file);
            String metadataHash = calculateMetadataHash(metadata);
            String previousFileHash = fileLastHash.getOrDefault(metadata.getFileId(), "0".repeat(64));
            
            Block.Transaction tx = new Block.Transaction();
            tx.setFileId(metadata.getFileId());
            tx.setFileName(metadata.getFileName());
            tx.setOperationType("UPLOAD");
            tx.setOperatorId(operatorId);
            tx.setFileSize(metadata.getFileSize());
            tx.setMetadataHash(metadataHash);
            tx.setContentHash(contentHash);
            tx.setPreviousHash(previousFileHash);
            
            return createBlock(Arrays.asList(tx), "UPLOAD", operatorId);
            
        } catch (Exception e) {
            logger.error("记录文件上传失败", e);
            return null;
        }
    }

    public Block recordFileDelete(FileMetadata metadata, String operatorId) {
        try {
            String metadataHash = calculateMetadataHash(metadata);
            String previousFileHash = fileLastHash.getOrDefault(metadata.getFileId(), "0".repeat(64));
            
            Block.Transaction tx = new Block.Transaction();
            tx.setFileId(metadata.getFileId());
            tx.setFileName(metadata.getFileName());
            tx.setOperationType("DELETE");
            tx.setOperatorId(operatorId);
            tx.setFileSize(metadata.getFileSize());
            tx.setMetadataHash(metadataHash);
            tx.setPreviousHash(previousFileHash);
            
            Block block = createBlock(Arrays.asList(tx), "DELETE", operatorId);
            
            fileLastHash.remove(metadata.getFileId());
            
            return block;
            
        } catch (Exception e) {
            logger.error("记录文件删除失败", e);
            return null;
        }
    }

    public Block recordFileRename(FileMetadata metadata, String oldName, String operatorId) {
        try {
            String metadataHash = calculateMetadataHash(metadata);
            String previousFileHash = fileLastHash.getOrDefault(metadata.getFileId(), "0".repeat(64));
            
            Block.Transaction tx = new Block.Transaction();
            tx.setFileId(metadata.getFileId());
            tx.setFileName(metadata.getFileName());
            tx.setOperationType("RENAME");
            tx.setOperatorId(operatorId);
            tx.setFileSize(metadata.getFileSize());
            tx.setMetadataHash(metadataHash);
            tx.setPreviousHash(previousFileHash);
            
            Block block = createBlock(Arrays.asList(tx), "RENAME", operatorId);
            
            fileLastHash.put(metadata.getFileId(), tx.calculateHash());
            
            return block;
            
        } catch (Exception e) {
            logger.error("记录文件重命名失败", e);
            return null;
        }
    }

    private Block createBlock(List<Block.Transaction> transactions, 
                              String operationType, String operatorId) throws SQLException {
        int lastIndex = blockchainDao.getLastBlockIndex();
        String lastHash = blockchainDao.getLastBlockHash();
        
        Block block = new Block(lastIndex + 1, lastHash);
        block.setTransactions(transactions);
        block.setOperationType(operationType);
        block.setOperatorId(operatorId);
        block.setMerkleRoot(Block.MerkleTree.buildMerkleRoot(transactions));
        block.setNonce(mineBlock(block));
        block.calculateHash();
        
        blockchainDao.saveBlock(block);
        
        for (Block.Transaction tx : transactions) {
            if (tx.getFileId() != null) {
                fileLastHash.put(tx.getFileId(), tx.calculateHash());
            }
        }
        
        logger.info("区块已创建: index=" + block.getIndex() + ", hash=" + block.getHash());
        
        return block;
    }

    public List<Block.Transaction> getFileHistory(String fileId) throws SQLException {
        return blockchainDao.getFileHistory(fileId);
    }

    public boolean verifyFileIntegrity(String fileId) throws SQLException {
        List<Block.Transaction> history = blockchainDao.getFileHistory(fileId);
        
        if (history.isEmpty()) {
            return true;
        }
        
        for (int i = 1; i < history.size(); i++) {
            Block.Transaction current = history.get(i);
            Block.Transaction previous = history.get(i - 1);
            
            if (!current.getPreviousHash().equals(previous.calculateHash())) {
                logger.error("文件历史验证失败: fileId=" + fileId + ", 交易 " + i + " 的前哈希不匹配");
                return false;
            }
        }
        
        logger.info("文件历史验证通过: fileId=" + fileId + ", 共 " + history.size() + " 条记录");
        return true;
    }

    public boolean verifyBlockchain() throws SQLException {
        return blockchainDao.verifyChain();
    }

    public Block getLastBlock() throws SQLException {
        return blockchainDao.getLastBlock();
    }

    public int getBlockCount() throws SQLException {
        return blockchainDao.getLastBlockIndex() + 1;
    }

    private String calculateFileHash(File file) {
        if (file == null || !file.exists()) {
            return "0".repeat(64);
        }
        
        try (FileInputStream fis = new FileInputStream(file)) {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[8192];
            int bytesRead;
            
            while ((bytesRead = fis.read(buffer)) != -1) {
                digest.update(buffer, 0, bytesRead);
            }
            
            byte[] hash = digest.digest();
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                String hex = Integer.toHexString(0xff & b);
                if (hex.length() == 1) {
                    hexString.append('0');
                }
                hexString.append(hex);
            }
            return hexString.toString();
            
        } catch (NoSuchAlgorithmException | IOException e) {
            logger.error("计算文件哈希失败", e);
            return "0".repeat(64);
        }
    }

    private String calculateMetadataHash(FileMetadata metadata) {
        if (metadata == null) {
            return "0".repeat(64);
        }
        
        String data = metadata.getFileId() +
                     metadata.getFileName() +
                     metadata.getFileSize() +
                     metadata.getOwnerId() +
                     metadata.getCreateTime();
        
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(data.getBytes());
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                String hex = Integer.toHexString(0xff & b);
                if (hex.length() == 1) {
                    hexString.append('0');
                }
                hexString.append(hex);
            }
            return hexString.toString();
            
        } catch (NoSuchAlgorithmException e) {
            logger.error("计算元数据哈希失败", e);
            return "0".repeat(64);
        }
    }
}
