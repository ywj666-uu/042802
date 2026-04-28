package com.distributed.common.model;

public enum UserRole {
    ADMIN("管理员"),
    NORMAL("普通用户");

    private final String description;

    UserRole(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
