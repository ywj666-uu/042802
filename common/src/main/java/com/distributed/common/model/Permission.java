package com.distributed.common.model;

import java.io.Serializable;

public class Permission implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String permissionId;
    private String fileId;
    private String userId;
    private PermissionType type;

    public Permission() {
    }

    public Permission(String permissionId, String fileId, String userId, PermissionType type) {
        this.permissionId = permissionId;
        this.fileId = fileId;
        this.userId = userId;
        this.type = type;
    }

    public String getPermissionId() {
        return permissionId;
    }

    public void setPermissionId(String permissionId) {
        this.permissionId = permissionId;
    }

    public String getFileId() {
        return fileId;
    }

    public void setFileId(String fileId) {
        this.fileId = fileId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public PermissionType getType() {
        return type;
    }

    public void setType(PermissionType type) {
        this.type = type;
    }
}
