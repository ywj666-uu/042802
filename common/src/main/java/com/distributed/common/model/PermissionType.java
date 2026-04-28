package com.distributed.common.model;

public enum PermissionType {
    READ("只读"),
    WRITE("读写"),
    FULL("完全控制");

    private final String description;

    PermissionType(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
