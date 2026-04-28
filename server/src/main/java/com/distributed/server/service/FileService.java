package com.distributed.server.service;

import com.distributed.common.model.*;
import com.distributed.common.util.FileUtil;
import com.distributed.common.util.IdGenerator;
import com.distributed.server.config.ServerConfig;
import com.distributed.server.storage.DataStorageManager;

import java.io.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;

public class FileService {
    private final DataStorageManager storageManager;
    private final ServerConfig config;
    private final String fileStorageDir;

    public FileService(DataStorageManager storageManager, ServerConfig config) {
        this.storageManager = storageManager;
        this.config = config;
        this.fileStorageDir = config.getFileStorageDirectory();
        createDirectory();
    }

    private void createDirectory() {
        File dir = new File(fileStorageDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
    }

    public FileMetadata uploadFile(String fileName, long fileSize, String ownerId) throws IOException {
        User user = storageManager.getUserById(ownerId);
        if (user == null) {
            throw new IOException("用户不存在");
        }

        if (!storageManager.hasEnoughSpace(ownerId, fileSize)) {
            throw new IOException("磁盘空间不足");
        }

        String userDir = fileStorageDir + File.separator + ownerId;
        File dir = new File(userDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }

        String uniqueFileName = generateUniqueFileName(userDir, fileName);
        String filePath = userDir + File.separator + uniqueFileName;

        FileMetadata metadata = storageManager.createFileMetadata(fileName, filePath, fileSize, ownerId);
        
        storageManager.updateUsedSpace(ownerId, fileSize);
        
        logOperation(user, OperationType.UPLOAD_FILE, fileName, metadata.getFileId(), true, null);
        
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

    public File getFileForDownload(String fileId, User user) throws IOException {
        FileMetadata metadata = storageManager.getFileById(fileId);
        if (metadata == null) {
            throw new IOException("文件不存在");
        }

        if (!storageManager.canRead(fileId, user.getUserId(), user)) {
            throw new IOException("没有权限访问此文件");
        }

        File file = new File(metadata.getFilePath());
        if (!file.exists()) {
            throw new IOException("文件已被删除");
        }

        logOperation(user, OperationType.DOWNLOAD_FILE, metadata.getFileName(), fileId, true, null);
        
        return file;
    }

    public boolean deleteFile(String fileId, User user) throws IOException {
        FileMetadata metadata = storageManager.getFileById(fileId);
        if (metadata == null) {
            return false;
        }

        if (!storageManager.canWrite(fileId, user.getUserId(), user)) {
            throw new IOException("没有权限删除此文件");
        }

        File file = new File(metadata.getFilePath());
        if (file.exists()) {
            file.delete();
        }

        storageManager.updateUsedSpace(metadata.getOwnerId(), -metadata.getFileSize());
        
        storageManager.deleteFile(fileId);
        
        logOperation(user, OperationType.DELETE_FILE, metadata.getFileName(), fileId, true, null);
        
        return true;
    }

    public boolean renameFile(String fileId, String newName, User user) throws IOException {
        FileMetadata metadata = storageManager.getFileById(fileId);
        if (metadata == null) {
            return false;
        }

        if (!storageManager.canWrite(fileId, user.getUserId(), user)) {
            throw new IOException("没有权限重命名此文件");
        }

        String oldName = metadata.getFileName();
        metadata.setFileName(newName);
        metadata.setFileType(FileUtil.getFileExtension(newName));
        metadata.setCategory(FileUtil.getFileCategory(newName));
        metadata.setLastModifyTime(LocalDateTime.now());
        
        storageManager.updateFileMetadata(metadata);
        
        logOperation(user, OperationType.RENAME_FILE, oldName + " -> " + newName, fileId, true, null);
        
        return true;
    }

    public List<FileMetadata> getUserFiles(String userId) {
        return storageManager.getFilesByOwner(userId);
    }

    public List<FileMetadata> getAllFiles(User user) {
        if (user.isAdmin()) {
            return storageManager.getAllFiles();
        }
        return getUserFiles(user.getUserId());
    }

    public List<FileMetadata> searchFiles(String keyword, User user) {
        List<FileMetadata> allFiles;
        if (user.isAdmin()) {
            allFiles = storageManager.getAllFiles();
        } else {
            allFiles = getUserFiles(user.getUserId());
        }

        if (keyword == null || keyword.trim().isEmpty()) {
            return allFiles;
        }

        String lowerKeyword = keyword.toLowerCase();
        return allFiles.stream()
            .filter(f -> f.getFileName().toLowerCase().contains(lowerKeyword) ||
                        (f.getDescription() != null && f.getDescription().toLowerCase().contains(lowerKeyword)))
            .collect(Collectors.toList());
    }

    public List<FileMetadata> searchFilesByCategory(FileCategory category, User user) {
        List<FileMetadata> allFiles;
        if (user.isAdmin()) {
            allFiles = storageManager.getAllFiles();
        } else {
            allFiles = getUserFiles(user.getUserId());
        }

        return allFiles.stream()
            .filter(f -> f.getCategory() == category)
            .collect(Collectors.toList());
    }

    public ShareLink createShareLink(String fileId, User user, int maxDownloads) throws IOException {
        FileMetadata metadata = storageManager.getFileById(fileId);
        if (metadata == null) {
            throw new IOException("文件不存在");
        }

        if (!metadata.getOwnerId().equals(user.getUserId()) && !user.isAdmin()) {
            throw new IOException("没有权限分享此文件");
        }

        ShareLink link = storageManager.createShareLink(fileId, user.getUserId(), maxDownloads);
        
        logOperation(user, OperationType.CREATE_SHARE_LINK, metadata.getFileName(), fileId, true, 
            "分享码: " + link.getShareCode());
        
        return link;
    }

    public boolean deleteShareLink(String linkId, User user) {
        ShareLink link = storageManager.getShareLinkById(linkId);
        if (link == null) {
            return false;
        }

        if (!link.getCreatorId().equals(user.getUserId()) && !user.isAdmin()) {
            return false;
        }

        FileMetadata metadata = storageManager.getFileById(link.getFileId());
        String fileName = metadata != null ? metadata.getFileName() : "未知文件";
        
        boolean result = storageManager.deleteShareLink(linkId);
        
        if (result) {
            logOperation(user, OperationType.DELETE_SHARE_LINK, fileName, link.getFileId(), true, null);
        }
        
        return result;
    }

    public ShareLink getShareLinkByCode(String shareCode) {
        return storageManager.getShareLinkByCode(shareCode);
    }

    public File getFileFromShareLink(ShareLink link, User requestUser) throws IOException {
        if (link == null) {
            throw new IOException("无效的分享链接");
        }

        if (!link.isActive() || link.isExpired() || link.hasReachedMaxDownloads()) {
            throw new IOException("分享链接已失效");
        }

        FileMetadata metadata = storageManager.getFileById(link.getFileId());
        if (metadata == null) {
            throw new IOException("文件不存在");
        }

        File file = new File(metadata.getFilePath());
        if (!file.exists()) {
            throw new IOException("文件已被删除");
        }

        storageManager.incrementShareLinkDownload(link.getLinkId());
        
        return file;
    }

    public void setFilePermission(String fileId, String targetUserId, PermissionType type, User operator) throws IOException {
        FileMetadata metadata = storageManager.getFileById(fileId);
        if (metadata == null) {
            throw new IOException("文件不存在");
        }

        if (!metadata.getOwnerId().equals(operator.getUserId()) && !operator.isAdmin()) {
            throw new IOException("没有权限修改此文件的权限");
        }

        User targetUser = storageManager.getUserById(targetUserId);
        if (targetUser == null) {
            throw new IOException("目标用户不存在");
        }

        Permission permission = new Permission();
        permission.setPermissionId(IdGenerator.generateId());
        permission.setFileId(fileId);
        permission.setUserId(targetUserId);
        permission.setType(type);
        
        storageManager.addPermission(permission);
        
        logOperation(operator, OperationType.MODIFY_PERMISSION, 
            metadata.getFileName() + " -> " + targetUser.getUsername() + "(" + type.getDescription() + ")", 
            fileId, true, null);
    }

    public List<Permission> getFilePermissions(String fileId, User user) throws IOException {
        FileMetadata metadata = storageManager.getFileById(fileId);
        if (metadata == null) {
            throw new IOException("文件不存在");
        }

        if (!metadata.getOwnerId().equals(user.getUserId()) && !user.isAdmin()) {
            throw new IOException("没有权限查看此文件的权限");
        }

        return storageManager.getFilePermissions(fileId);
    }

    public FileMetadata getFileMetadata(String fileId) {
        return storageManager.getFileById(fileId);
    }

    private void logOperation(User user, OperationType type, String fileName, String fileId, boolean success, String errorMsg) {
        OperationLog log = new OperationLog();
        log.setUserId(user.getUserId());
        log.setUsername(user.getUsername());
        log.setOperationType(type);
        log.setTargetFileId(fileId);
        log.setTargetFileName(fileName);
        log.setSuccess(success);
        log.setErrorMessage(errorMsg);
        log.setDescription(type.getDescription() + ": " + fileName);
        storageManager.addOperationLog(log);
    }
}
