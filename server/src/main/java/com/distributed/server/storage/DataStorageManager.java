package com.distributed.server.storage;

import com.distributed.common.model.*;
import com.distributed.common.util.IdGenerator;
import com.distributed.common.util.SecurityUtil;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class DataStorageManager {
    private static DataStorageManager instance;
    
    private final String dataDirectory;
    private final String usersFile;
    private final String filesFile;
    private final String permissionsFile;
    private final String shareLinksFile;
    private final String diskQuotasFile;
    private final String operationLogsFile;
    
    private final Map<String, User> users = new ConcurrentHashMap<>();
    private final Map<String, FileMetadata> files = new ConcurrentHashMap<>();
    private final Map<String, List<Permission>> filePermissions = new ConcurrentHashMap<>();
    private final Map<String, ShareLink> shareLinks = new ConcurrentHashMap<>();
    private final Map<String, DiskQuota> diskQuotas = new ConcurrentHashMap<>();
    private final List<OperationLog> operationLogs = Collections.synchronizedList(new ArrayList<>());

    private DataStorageManager(String dataDirectory) {
        this.dataDirectory = dataDirectory;
        this.usersFile = dataDirectory + File.separator + "users.dat";
        this.filesFile = dataDirectory + File.separator + "files.dat";
        this.permissionsFile = dataDirectory + File.separator + "permissions.dat";
        this.shareLinksFile = dataDirectory + File.separator + "sharelinks.dat";
        this.diskQuotasFile = dataDirectory + File.separator + "quotas.dat";
        this.operationLogsFile = dataDirectory + File.separator + "logs.dat";
        
        createDirectory();
        loadAllData();
    }

    public static synchronized DataStorageManager getInstance(String dataDirectory) {
        if (instance == null) {
            instance = new DataStorageManager(dataDirectory);
        }
        return instance;
    }

    private void createDirectory() {
        File dir = new File(dataDirectory);
        if (!dir.exists()) {
            dir.mkdirs();
        }
    }

    private void loadAllData() {
        loadUsers();
        loadFiles();
        loadPermissions();
        loadShareLinks();
        loadDiskQuotas();
        loadOperationLogs();
    }

    public void saveAllData() {
        saveUsers();
        saveFiles();
        savePermissions();
        saveShareLinks();
        saveDiskQuotas();
        saveOperationLogs();
    }

    @SuppressWarnings("unchecked")
    private void loadUsers() {
        File file = new File(usersFile);
        if (file.exists()) {
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
                Map<String, User> loadedUsers = (Map<String, User>) ois.readObject();
                users.putAll(loadedUsers);
            } catch (Exception e) {
                System.err.println("加载用户数据失败: " + e.getMessage());
            }
        }
    }

    private void saveUsers() {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(usersFile))) {
            oos.writeObject(users);
        } catch (Exception e) {
            System.err.println("保存用户数据失败: " + e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void loadFiles() {
        File file = new File(filesFile);
        if (file.exists()) {
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
                Map<String, FileMetadata> loadedFiles = (Map<String, FileMetadata>) ois.readObject();
                files.putAll(loadedFiles);
            } catch (Exception e) {
                System.err.println("加载文件数据失败: " + e.getMessage());
            }
        }
    }

    private void saveFiles() {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(filesFile))) {
            oos.writeObject(files);
        } catch (Exception e) {
            System.err.println("保存文件数据失败: " + e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void loadPermissions() {
        File file = new File(permissionsFile);
        if (file.exists()) {
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
                Map<String, List<Permission>> loadedPermissions = (Map<String, List<Permission>>) ois.readObject();
                filePermissions.putAll(loadedPermissions);
            } catch (Exception e) {
                System.err.println("加载权限数据失败: " + e.getMessage());
            }
        }
    }

    private void savePermissions() {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(permissionsFile))) {
            oos.writeObject(filePermissions);
        } catch (Exception e) {
            System.err.println("保存权限数据失败: " + e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void loadShareLinks() {
        File file = new File(shareLinksFile);
        if (file.exists()) {
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
                Map<String, ShareLink> loadedLinks = (Map<String, ShareLink>) ois.readObject();
                shareLinks.putAll(loadedLinks);
            } catch (Exception e) {
                System.err.println("加载分享链接数据失败: " + e.getMessage());
            }
        }
    }

    private void saveShareLinks() {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(shareLinksFile))) {
            oos.writeObject(shareLinks);
        } catch (Exception e) {
            System.err.println("保存分享链接数据失败: " + e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void loadDiskQuotas() {
        File file = new File(diskQuotasFile);
        if (file.exists()) {
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
                Map<String, DiskQuota> loadedQuotas = (Map<String, DiskQuota>) ois.readObject();
                diskQuotas.putAll(loadedQuotas);
            } catch (Exception e) {
                System.err.println("加载磁盘配额数据失败: " + e.getMessage());
            }
        }
    }

    private void saveDiskQuotas() {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(diskQuotasFile))) {
            oos.writeObject(diskQuotas);
        } catch (Exception e) {
            System.err.println("保存磁盘配额数据失败: " + e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private void loadOperationLogs() {
        File file = new File(operationLogsFile);
        if (file.exists()) {
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
                List<OperationLog> loadedLogs = (List<OperationLog>) ois.readObject();
                operationLogs.addAll(loadedLogs);
            } catch (Exception e) {
                System.err.println("加载操作日志数据失败: " + e.getMessage());
            }
        }
    }

    private void saveOperationLogs() {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(operationLogsFile))) {
            oos.writeObject(operationLogs);
        } catch (Exception e) {
            System.err.println("保存操作日志数据失败: " + e.getMessage());
        }
    }

    public User createUser(String username, String password, UserRole role) {
        String userId = IdGenerator.generateId();
        String encryptedPassword = SecurityUtil.encryptPassword(password);
        User user = new User(userId, username, encryptedPassword, role);
        users.put(userId, user);
        saveUsers();
        return user;
    }

    public User getUserById(String userId) {
        return users.get(userId);
    }

    public User getUserByUsername(String username) {
        for (User user : users.values()) {
            if (user.getUsername().equals(username)) {
                return user;
            }
        }
        return null;
    }

    public List<User> getAllUsers() {
        return new ArrayList<>(users.values());
    }

    public boolean deleteUser(String userId) {
        if (users.remove(userId) != null) {
            saveUsers();
            return true;
        }
        return false;
    }

    public void updateUser(User user) {
        users.put(user.getUserId(), user);
        saveUsers();
    }

    public boolean hasUser(String username) {
        return getUserByUsername(username) != null;
    }

    public FileMetadata createFileMetadata(String fileName, String filePath, long fileSize, String ownerId) {
        String fileId = IdGenerator.generateId();
        FileMetadata metadata = new FileMetadata();
        metadata.setFileId(fileId);
        metadata.setFileName(fileName);
        metadata.setFilePath(filePath);
        metadata.setFileSize(fileSize);
        metadata.setOwnerId(ownerId);
        metadata.setFileType(com.distributed.common.util.FileUtil.getFileExtension(fileName));
        metadata.setCategory(com.distributed.common.util.FileUtil.getFileCategory(fileName));
        
        files.put(fileId, metadata);
        saveFiles();
        return metadata;
    }

    public FileMetadata getFileById(String fileId) {
        return files.get(fileId);
    }

    public List<FileMetadata> getFilesByOwner(String ownerId) {
        List<FileMetadata> result = new ArrayList<>();
        for (FileMetadata file : files.values()) {
            if (file.getOwnerId().equals(ownerId)) {
                result.add(file);
            }
        }
        return result;
    }

    public List<FileMetadata> getAllFiles() {
        return new ArrayList<>(files.values());
    }

    public boolean deleteFile(String fileId) {
        if (files.remove(fileId) != null) {
            filePermissions.remove(fileId);
            saveFiles();
            savePermissions();
            return true;
        }
        return false;
    }

    public void updateFileMetadata(FileMetadata metadata) {
        files.put(metadata.getFileId(), metadata);
        saveFiles();
    }

    public void addPermission(Permission permission) {
        List<Permission> permissions = filePermissions.computeIfAbsent(permission.getFileId(), k -> new ArrayList<>());
        permissions.removeIf(p -> p.getUserId().equals(permission.getUserId()));
        permissions.add(permission);
        savePermissions();
    }

    public List<Permission> getFilePermissions(String fileId) {
        return new ArrayList<>(filePermissions.getOrDefault(fileId, new ArrayList<>()));
    }

    public Permission getUserPermission(String fileId, String userId) {
        List<Permission> permissions = filePermissions.getOrDefault(fileId, new ArrayList<>());
        for (Permission p : permissions) {
            if (p.getUserId().equals(userId)) {
                return p;
            }
        }
        return null;
    }

    public boolean canRead(String fileId, String userId, User user) {
        if (user.isAdmin()) {
            return true;
        }
        FileMetadata file = getFileById(fileId);
        if (file != null && file.getOwnerId().equals(userId)) {
            return true;
        }
        if (file != null && file.isPublic()) {
            return true;
        }
        Permission permission = getUserPermission(fileId, userId);
        return permission != null;
    }

    public boolean canWrite(String fileId, String userId, User user) {
        if (user.isAdmin()) {
            return true;
        }
        FileMetadata file = getFileById(fileId);
        if (file != null && file.getOwnerId().equals(userId)) {
            return true;
        }
        Permission permission = getUserPermission(fileId, userId);
        return permission != null && 
               (permission.getType() == PermissionType.WRITE || permission.getType() == PermissionType.FULL);
    }

    public ShareLink createShareLink(String fileId, String creatorId, int maxDownloads) {
        String linkId = IdGenerator.generateId();
        String shareCode = IdGenerator.generateShareCode();
        
        ShareLink link = new ShareLink();
        link.setLinkId(linkId);
        link.setFileId(fileId);
        link.setShareCode(shareCode);
        link.setCreatorId(creatorId);
        link.setMaxDownloads(maxDownloads);
        
        shareLinks.put(linkId, link);
        saveShareLinks();
        return link;
    }

    public ShareLink getShareLinkById(String linkId) {
        return shareLinks.get(linkId);
    }

    public ShareLink getShareLinkByCode(String shareCode) {
        for (ShareLink link : shareLinks.values()) {
            if (link.getShareCode().equals(shareCode) && link.isActive() && !link.isExpired() && !link.hasReachedMaxDownloads()) {
                return link;
            }
        }
        return null;
    }

    public List<ShareLink> getShareLinksByCreator(String creatorId) {
        List<ShareLink> result = new ArrayList<>();
        for (ShareLink link : shareLinks.values()) {
            if (link.getCreatorId().equals(creatorId)) {
                result.add(link);
            }
        }
        return result;
    }

    public boolean deleteShareLink(String linkId) {
        if (shareLinks.remove(linkId) != null) {
            saveShareLinks();
            return true;
        }
        return false;
    }

    public void incrementShareLinkDownload(String linkId) {
        ShareLink link = shareLinks.get(linkId);
        if (link != null) {
            link.setDownloadCount(link.getDownloadCount() + 1);
            saveShareLinks();
        }
    }

    public DiskQuota getDiskQuota(String userId) {
        return diskQuotas.get(userId);
    }

    public void createDiskQuota(String userId, long totalQuota) {
        DiskQuota quota = new DiskQuota();
        quota.setQuotaId(IdGenerator.generateId());
        quota.setUserId(userId);
        quota.setTotalQuota(totalQuota);
        quota.setUsedSpace(0);
        diskQuotas.put(userId, quota);
        saveDiskQuotas();
    }

    public void updateUsedSpace(String userId, long delta) {
        DiskQuota quota = diskQuotas.get(userId);
        if (quota != null) {
            quota.setUsedSpace(Math.max(0, quota.getUsedSpace() + delta));
            saveDiskQuotas();
        }
    }

    public boolean hasEnoughSpace(String userId, long requiredSpace) {
        DiskQuota quota = diskQuotas.get(userId);
        if (quota == null) {
            return true;
        }
        return quota.getUsedSpace() + requiredSpace <= quota.getTotalQuota();
    }

    public void addOperationLog(OperationLog log) {
        log.setLogId(IdGenerator.generateId());
        operationLogs.add(log);
        if (operationLogs.size() > 10000) {
            operationLogs.subList(0, operationLogs.size() - 5000).clear();
        }
        saveOperationLogs();
    }

    public List<OperationLog> getOperationLogsByUser(String userId) {
        List<OperationLog> result = new ArrayList<>();
        for (OperationLog log : operationLogs) {
            if (log.getUserId().equals(userId)) {
                result.add(log);
            }
        }
        return result;
    }

    public List<OperationLog> getAllOperationLogs() {
        return new ArrayList<>(operationLogs);
    }
}
