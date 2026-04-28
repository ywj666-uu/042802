package com.distributed.common.model;

public enum TransferStatus {
    PENDING("等待中"),
    TRANSFERRING("传输中"),
    PAUSED("已暂停"),
    COMPLETED("已完成"),
    FAILED("失败"),
    CANCELLED("已取消");

    private final String description;

    TransferStatus(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
