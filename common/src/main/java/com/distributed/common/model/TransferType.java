package com.distributed.common.model;

public enum TransferType {
    UPLOAD("上传"),
    DOWNLOAD("下载");

    private final String description;

    TransferType(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
