package com.distributed.common.model;

public enum OperationType {
    LOGIN("用户登录"),
    LOGOUT("用户登出"),
    UPLOAD_FILE("上传文件"),
    DOWNLOAD_FILE("下载文件"),
    DELETE_FILE("删除文件"),
    RENAME_FILE("重命名文件"),
    MOVE_FILE("移动文件"),
    COPY_FILE("复制文件"),
    CREATE_SHARE_LINK("创建分享链接"),
    DELETE_SHARE_LINK("删除分享链接"),
    SEARCH_FILE("搜索文件"),
    BROWSE_FILE("浏览文件"),
    MODIFY_PERMISSION("修改权限"),
    CREATE_USER("创建用户"),
    DELETE_USER("删除用户"),
    MODIFY_USER("修改用户"),
    MODIFY_QUOTA("修改配额");

    private final String description;

    OperationType(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
