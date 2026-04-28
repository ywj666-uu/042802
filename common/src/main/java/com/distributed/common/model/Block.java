package com.distributed.common.model;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

public class Block implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private int index;
    private String previousHash;
    private String hash;
    private long timestamp;
    private int nonce;
    private String merkleRoot;
    private List<Transaction> transactions;
    private String operationType;
    private String operatorId;

    public Block() {
        this.timestamp = System.currentTimeMillis();
        this.transactions = new ArrayList<>();
    }

    public Block(int index, String previousHash) {
        this.index = index;
        this.previousHash = previousHash;
        this.timestamp = System.currentTimeMillis();
        this.transactions = new ArrayList<>();
    }

    public static String calculateHash(int index, String previousHash, long timestamp, 
                                        int nonce, String merkleRoot) {
        String data = index + previousHash + timestamp + nonce + merkleRoot;
        return sha256(data);
    }

    public void calculateHash() {
        this.merkleRoot = MerkleTree.buildMerkleRoot(transactions);
        this.hash = calculateHash(index, previousHash, timestamp, nonce, merkleRoot);
    }

    private static String sha256(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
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
            throw new RuntimeException("SHA-256 algorithm not found", e);
        }
    }

    public static class Transaction implements Serializable {
        private static final long serialVersionUID = 1L;
        
        private String transactionId;
        private String fileId;
        private String fileName;
        private String operationType;
        private String operatorId;
        private long fileSize;
        private String metadataHash;
        private String contentHash;
        private long timestamp;
        private String previousHash;

        public Transaction() {
            this.timestamp = System.currentTimeMillis();
        }

        public String calculateHash() {
            String data = transactionId + fileId + fileName + operationType + 
                         operatorId + fileSize + metadataHash + contentHash + 
                         timestamp + previousHash;
            return sha256(data);
        }

        public String getTransactionId() {
            return transactionId;
        }

        public void setTransactionId(String transactionId) {
            this.transactionId = transactionId;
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

        public String getOperationType() {
            return operationType;
        }

        public void setOperationType(String operationType) {
            this.operationType = operationType;
        }

        public String getOperatorId() {
            return operatorId;
        }

        public void setOperatorId(String operatorId) {
            this.operatorId = operatorId;
        }

        public long getFileSize() {
            return fileSize;
        }

        public void setFileSize(long fileSize) {
            this.fileSize = fileSize;
        }

        public String getMetadataHash() {
            return metadataHash;
        }

        public void setMetadataHash(String metadataHash) {
            this.metadataHash = metadataHash;
        }

        public String getContentHash() {
            return contentHash;
        }

        public void setContentHash(String contentHash) {
            this.contentHash = contentHash;
        }

        public long getTimestamp() {
            return timestamp;
        }

        public void setTimestamp(long timestamp) {
            this.timestamp = timestamp;
        }

        public String getPreviousHash() {
            return previousHash;
        }

        public void setPreviousHash(String previousHash) {
            this.previousHash = previousHash;
        }
    }

    public static class MerkleTree {
        public static String buildMerkleRoot(List<Transaction> transactions) {
            if (transactions == null || transactions.isEmpty()) {
                return sha256("0");
            }

            List<String> treeLayer = new ArrayList<>();
            for (Transaction tx : transactions) {
                treeLayer.add(tx.calculateHash());
            }

            while (treeLayer.size() > 1) {
                List<String> newTreeLayer = new ArrayList<>();
                
                for (int i = 0; i < treeLayer.size(); i += 2) {
                    String left = treeLayer.get(i);
                    String right = (i + 1 < treeLayer.size()) ? treeLayer.get(i + 1) : left;
                    String combined = sha256(left + right);
                    newTreeLayer.add(combined);
                }
                
                treeLayer = newTreeLayer;
            }

            return treeLayer.get(0);
        }

        public static List<String> buildMerkleProof(List<Transaction> transactions, int index) {
            List<String> proof = new ArrayList<>();
            
            if (transactions == null || transactions.isEmpty() || 
                index < 0 || index >= transactions.size()) {
                return proof;
            }

            List<String> treeLayer = new ArrayList<>();
            for (Transaction tx : transactions) {
                treeLayer.add(tx.calculateHash());
            }

            while (treeLayer.size() > 1) {
                List<String> newTreeLayer = new ArrayList<>();
                
                for (int i = 0; i < treeLayer.size(); i += 2) {
                    String left = treeLayer.get(i);
                    String right = (i + 1 < treeLayer.size()) ? treeLayer.get(i + 1) : left;
                    
                    if (i == index) {
                        proof.add(right);
                    } else if (i + 1 == index) {
                        proof.add(left);
                    }
                    
                    String combined = sha256(left + right);
                    newTreeLayer.add(combined);
                }
                
                treeLayer = newTreeLayer;
                index = index / 2;
            }

            return proof;
        }

        public static boolean verifyProof(String root, String leaf, List<String> proof, int index) {
            String currentHash = leaf;
            
            for (String proofHash : proof) {
                if (index % 2 == 0) {
                    currentHash = sha256(currentHash + proofHash);
                } else {
                    currentHash = sha256(proofHash + currentHash);
                }
                index = index / 2;
            }
            
            return currentHash.equals(root);
        }
    }

    public int getIndex() {
        return index;
    }

    public void setIndex(int index) {
        this.index = index;
    }

    public String getPreviousHash() {
        return previousHash;
    }

    public void setPreviousHash(String previousHash) {
        this.previousHash = previousHash;
    }

    public String getHash() {
        return hash;
    }

    public void setHash(String hash) {
        this.hash = hash;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public int getNonce() {
        return nonce;
    }

    public void setNonce(int nonce) {
        this.nonce = nonce;
    }

    public String getMerkleRoot() {
        return merkleRoot;
    }

    public void setMerkleRoot(String merkleRoot) {
        this.merkleRoot = merkleRoot;
    }

    public List<Transaction> getTransactions() {
        return transactions;
    }

    public void setTransactions(List<Transaction> transactions) {
        this.transactions = transactions;
    }

    public String getOperationType() {
        return operationType;
    }

    public void setOperationType(String operationType) {
        this.operationType = operationType;
    }

    public String getOperatorId() {
        return operatorId;
    }

    public void setOperatorId(String operatorId) {
        this.operatorId = operatorId;
    }
}
