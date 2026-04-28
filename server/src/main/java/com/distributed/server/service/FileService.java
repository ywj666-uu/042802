package com.distributed.server.service;

import com.distributed.common.model.*;
import com.distributed.server.manager.TransactionTemplate;
import com.distributed.server.storage.dao.*;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

public class FileService {
    private static final Logger logger = LogManager.getLogger(FileService.class);
    
    private final FileDao fileDao;
    private final PermissionDao permissionDao;
    private final ShareLinkDao shareLinkDao;
    private final OperationLogDao logDao;
    private final DiskQuotaDao quotaDao;
    private final TransactionTemplate transactionTemplate;
    private final String fileStorageDir;

    public FileService(FileDao fileDao, PermissionDao permissionDao, 
                        ShareLinkDao shareLinkDao, OperationLogDao logDao,
                        DiskQuotaDao quotaDao, TransactionTemplate transactionTemplate,
                        String fileStorageDir) {
        this.fileDao = fileDao;
        this.permissionDao = permissionDao;
        this.shareLinkDao = shareLinkDao;
        this.logDao = logDao;
        this.quotaDao = quotaDao;
        this.transactionTemplate = transactionTemplate;
        this.fileStorageDir = fileStorageDir;
        
        createStorageDirectory();
    }

    private void createStorageDirectory() {
        File dir = new File(fileStorageDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
    }

    public FileMetadata uploadFile(String fileName, long fileSize, String ownerId) throws Exception {
        String userDir = fileStorageDir + File.separator + ownerId;
        new File(userDir).mkdirs();
        
        String uniqueFileName = generateUniqueFileName(userDir, fileName);
        String filePath = userDir + File.separator + uniqueFileName;
        
        if (!quotaDao.hasEnoughSpace(ownerId, fileSize)) {
            throw new Exception("磁盘空间不足");
        }
        
        FileMetadata metadata = transactionTemplate.execute(() -> {
            FileMetadata meta = new FileMetadata();
            meta.setFileName(fileName);
            meta.setFilePath(filePath);
            meta.setFileSize(fileSize);
            meta.setOwnerId(ownerId);
            meta.setFileType(com.distributed.common.util.FileUtil.getFileExtension(fileName));
            meta.setCategory(com.distributed.common.util.FileUtil.getFileCategory(fileName));
            
            meta = fileDao.createFile(meta);
            
            quotaDao.updateUsedSpace(ownerId, fileSize);
            
            return meta;
        });
        
        logOperation(ownerId, OperationType.UPLOAD_FILE, fileName, metadata.getFileId(), true, null);
        
        logger.info("文件上传成功: " + fileName + ", 大小: " + fileSize);
        
        return metadata;
    }

    private String generateUniqueFileName(String directory, String originalName) {
        String baseName = originalName;
        String extension = "";
        int dotIndex = originalName.lastIndexOf('.');
        if (dotIndex > 0) {
            baseName = originalName.substring(0, dotIndex);
            extension = originalName.substring(dotIndex);
        }

        String testName = originalName;
        int counter = 1;
        while (new File(directory, testName).exists()) {
            testName = baseName + "(" + counter + ")" + extension;
            counter++;
        }
        return testName;
    }

    public File getFileForDownload(String fileId, User user) throws Exception {
        Optional<FileMetadata> metadataOpt = fileDao.findById(fileId);
        if (metadataOpt.isEmpty()) {
            throw new Exception("文件不存在");
        }
        
        FileMetadata metadata = metadataOpt.get();
        
        if (!canRead(fileId, user)) {
            throw new Exception("没有权限访问此文件");
        }

        File file = new File(metadata.getFilePath());
        if (!file.exists()) {
            throw new Exception("文件已被删除");
        }

        logOperation(user.getUserId(), OperationType.DOWNLOAD_FILE, 
            metadata.getFileName(), fileId, true, null);
        
        return file;
    }

    public boolean deleteFile(String fileId, User user) throws Exception {
        Optional<FileMetadata> metadataOpt = fileDao.findById(fileId);
        if (metadataOpt.isEmpty()) {
            return false;
        }
        
        FileMetadata metadata = metadataOpt.get();
        
        if (!canWrite(fileId, user)) {
            throw new Exception("没有权限删除此文件");
        }

        File file = new File(metadata.getFilePath());
        if (file.exists()) {
            file.delete();
        }

        transactionTemplate.execute(() -> {
            quotaDao.updateUsedSpace(metadata.getOwnerId(), -metadata.getFileSize());
            fileDao.delete(fileId);
            return null;
        });
        
        logOperation(user.getUserId(), OperationType.DELETE_FILE, 
            metadata.getFileName(), fileId, true, null);
        
        logger.info("文件删除成功: " + metadata.getFileName());
        
        return true;
    }

    public boolean renameFile(String fileId, String newName, User user) throws Exception {
        Optional<FileMetadata> metadataOpt = fileDao.findById(fileId);
        if (metadataOpt.isEmpty()) {
            return false;
        }
        
        FileMetadata metadata = metadataOpt.get();
        
        if (!canWrite(fileId, user)) {
            throw new Exception("没有权限重命名此文件");
        }

        String oldName = metadata.getFileName();
        metadata.setFileName(newName);
        metadata.setFileType(com.distributed.common.util.FileUtil.getFileExtension(newName));
        metadata.setCategory(com.distributed.common.util.FileUtil.getFileCategory(newName));
        
        fileDao.update(metadata);
        
        logOperation(user.getUserId(), OperationType.RENAME_FILE, 
            oldName + " -> " + newName, fileId, true, null);
        
        logger.info("文件重命名成功: " + oldName + " -> " + newName);
        
        return true;
    }

    public List<FileMetadata> getUserFiles(String ownerId) throws SQLException {
        return fileDao.findByOwnerId(ownerId);
    }

    public List<FileMetadata> getAllFiles() throws SQLException {
        return fileDao.findAll();
    }

    public List<FileMetadata> searchFiles(String keyword) throws SQLException {
        if (keyword == null || keyword.isEmpty()) {
            return fileDao.findAll();
        }
        return fileDao.searchByName(keyword);
    }

    public List<FileMetadata> searchFiles(String keyword, String ownerId) throws SQLException {
        List<FileMetadata> files = fileDao.findByOwnerId(ownerId);
        
        if (keyword == null || keyword.isEmpty()) {
            return files;
        }
        
        String lowerKeyword = keyword.toLowerCase();
        files.removeIf(f -> !f.getFileName().toLowerCase().contains(lowerKeyword));
        return files;
    }

    public List<FileMetadata> searchFilesByCategory(FileCategory category) throws SQLException {
        return fileDao.findByCategory(category);
    }

    public List<FileMetadata> searchFilesByCategory(FileCategory category, String ownerId) throws SQLException {
        List<FileMetadata> files = fileDao.findByOwnerId(ownerId);
        files.removeIf(f -> f.getCategory() != category);
        return files;
    }

    public ShareLink createShareLink(String fileId, User creator, int maxDownloads) throws Exception {
        Optional<FileMetadata> metadataOpt = fileDao.findById(fileId);
        if (metadataOpt.isEmpty()) {
            throw new Exception("文件不存在");
        }
        
        FileMetadata metadata = metadataOpt.get();
        
        if (!metadata.getOwnerId().equals(creator.getUserId()) && !creator.isAdmin()) {
            throw new Exception("没有权限分享此文件");
        }
        
        ShareLink link = new ShareLink();
        link.setFileId(fileId);
        link.setCreatorId(creator.getUserId());
        link.setMaxDownloads(maxDownloads);
        
        link = shareLinkDao.createShareLink(link);
        
        logOperation(creator.getUserId(), OperationType.CREATE_SHARE_LINK, 
            metadata.getFileName(), fileId, true, "分享码: " + link.getShareCode());
        
        logger.info("分享链接创建成功: fileId=" + fileId + ", code=" + link.getShareCode());
        
        return link;
    }

    public boolean deleteShareLink(String linkId, User user) throws Exception {
        Optional<ShareLink> linkOpt = shareLinkDao.findById(linkId);
        if (linkOpt.isEmpty()) {
            return false;
        }
        
        ShareLink link = linkOpt.get();
        
        if (!link.getCreatorId().equals(user.getUserId()) && !user.isAdmin()) {
            throw new Exception("没有权限删除此分享链接");
        }
        
        boolean result = shareLinkDao.delete(linkId);
        
        if (result) {
            Optional<FileMetadata> metadataOpt = fileDao.findById(link.getFileId());
            String fileName = metadataOpt.map(FileMetadata::getFileName).orElse("未知文件");
            
            logOperation(user.getUserId(), OperationType.DELETE_SHARE_LINK, 
                fileName, link.getFileId(), true, null);
            
            logger.info("分享链接删除成功: linkId=" + linkId);
        }
        
        return result;
    }

    public FileMetadata getFileByShareCode(String shareCode) throws Exception {
        Optional<ShareLink> linkOpt = shareLinkDao.findByShareCode(shareCode);
        if (linkOpt.isEmpty()) {
            throw new Exception("无效的分享链接或已过期");
        }
        
        ShareLink link = linkOpt.get();
        Optional<FileMetadata> metadataOpt = fileDao.findById(link.getFileId());
        
        if (metadataOpt.isEmpty()) {
            throw new Exception("文件不存在");
        }
        
        return metadataOpt.get();
    }

    public void setFilePermission(String fileId, String targetUserId, 
                                   PermissionType type, User operator) throws Exception {
        Optional<FileMetadata> metadataOpt = fileDao.findById(fileId);
        if (metadataOpt.isEmpty()) {
            throw new Exception("文件不存在");
        }
        
        FileMetadata metadata = metadataOpt.get();
        
        if (!metadata.getOwnerId().equals(operator.getUserId()) && !operator.isAdmin()) {
            throw new Exception("没有权限修改此文件的权限");
        }
        
        Permission permission = new Permission();
        permission.setFileId(fileId);
        permission.setUserId(targetUserId);
        permission.setType(type);
        
        permissionDao.createPermission(permission);
        
        logOperation(operator.getUserId(), OperationType.MODIFY_PERMISSION, 
            metadata.getFileName() + " -> " + targetUserId + "(" + type.getDescription() + ")", 
            fileId, true, null);
        
        logger.info("文件权限修改成功: fileId=" + fileId + 
            ", userId=" + targetUserId + ", type=" + type);
    }

    public boolean canRead(String fileId, User user) throws SQLException {
        return canRead(fileId, user.getUserId(), user.isAdmin());
    }

    public boolean canRead(String fileId, String userId) throws SQLException {
        return canRead(fileId, userId, false);
    }

    private boolean canRead(String fileId, String userId, boolean isAdmin) throws SQLException {
        if (isAdmin) {
            return true;
        }
        
        Optional<FileMetadata> metadataOpt = fileDao.findById(fileId);
        if (metadataOpt.isEmpty()) {
            return false;
        }
        
        FileMetadata metadata = metadataOpt.get();
        
        if (metadata.getOwnerId().equals(userId)) {
            return true;
        }
        
        if (metadata.isPublic()) {
            return true;
        }
        
        return permissionDao.canRead(fileId, userId);
    }

    public boolean canWrite(String fileId, User user) throws SQLException {
        if (user.isAdmin()) {
            return true;
        }
        
        Optional<FileMetadata> metadataOpt = fileDao.findById(fileId);
        if (metadataOpt.isEmpty()) {
            return false;
        }
        
        FileMetadata metadata = metadataOpt.get();
        
        if (metadata.getOwnerId().equals(user.getUserId())) {
            return true;
        }
        
        return permissionDao.canWrite(fileId, user.getUserId());
    }

    public FileMetadata getFileMetadata(String fileId) throws SQLException {
        return fileDao.findById(fileId).orElse(null);
    }

    private void logOperation(String userId, OperationType type, 
                               String fileName, String fileId, boolean success, String errorMsg) {
        try {
            OperationLog log = new OperationLog();
            log.setUserId(userId);
            log.setOperationType(type);
            log.setTargetFileId(fileId);
            log.setTargetFileName(fileName);
            log.setSuccess(success);
            log.setErrorMessage(errorMsg);
            log.setDescription(type.getDescription() + ": " + fileName);
            logDao.createLog(log);
        } catch (SQLException e) {
            logger.error("记录操作日志失败", e);
        }
    }
}
