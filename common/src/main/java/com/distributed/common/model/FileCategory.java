package com.distributed.common.model;

public enum FileCategory {
    DOCUMENT("文档", new String[]{".txt", ".doc", ".docx", ".pdf", ".xls", ".xlsx", ".ppt", ".pptx"}),
    IMAGE("图片", new String[]{".jpg", ".jpeg", ".png", ".gif", ".bmp", ".webp"}),
    VIDEO("视频", new String[]{".mp4", ".avi", ".mov", ".wmv", ".flv", ".mkv"}),
    AUDIO("音频", new String[]{".mp3", ".wav", ".flac", ".aac", ".ogg"}),
    ARCHIVE("压缩包", new String[]{".zip", ".rar", ".7z", ".tar", ".gz"}),
    OTHER("其他", new String[]{});

    private final String description;
    private final String[] extensions;

    FileCategory(String description, String[] extensions) {
        this.description = description;
        this.extensions = extensions;
    }

    public String getDescription() {
        return description;
    }

    public String[] getExtensions() {
        return extensions;
    }

    public static FileCategory fromExtension(String extension) {
        if (extension == null || extension.isEmpty()) {
            return OTHER;
        }
        String ext = extension.toLowerCase();
        for (FileCategory category : values()) {
            for (String supportedExt : category.extensions) {
                if (supportedExt.equals(ext)) {
                    return category;
                }
            }
        }
        return OTHER;
    }
}
