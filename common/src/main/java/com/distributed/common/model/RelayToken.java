package com.distributed.common.model;

import java.io.Serializable;

public class RelayToken implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String tokenId;
    private String userId;
    private String sessionId;
    private String fileId;
    private String fileName;
    private long fileSize;
    private long transferredSize;
    private TransferType transferType;
    
    private String sourceDevice;
    private String sourceDeviceType;
    private String targetDevice;
    private String targetDeviceType;
    
    private String serverHost;
    private int serverTcpPort;
    private int serverUdpPort;
    
    private long createTime;
    private long expireTime;
    private long claimedTime;
    
    private RelayStatus status;
    private String verificationCode;
    private String encryptedData;
    private String signature;

    public RelayToken() {
        this.createTime = System.currentTimeMillis();
        this.status = RelayStatus.CREATED;
    }

    public enum RelayStatus {
        CREATED("已创建"),
        SCANNED("已扫码"),
        CLAIMED("已认领"),
        TRANSFERRING("传输中"),
        COMPLETED("已完成"),
        EXPIRED("已过期"),
        CANCELLED("已取消");
        
        private final String description;
        
        RelayStatus(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }

    public enum DeviceType {
        PC("电脑"),
        MOBILE("手机"),
        TABLET("平板"),
        UNKNOWN("未知");
        
        private final String description;
        
        DeviceType(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }

    public String generateQRContent() {
        StringBuilder sb = new StringBuilder();
        sb.append("fshare://relay?");
        sb.append("token=").append(tokenId);
        sb.append("&uid=").append(userId);
        sb.append("&sid=").append(sessionId);
        sb.append("&fid=").append(fileId);
        sb.append("&fn=").append(encodeURL(fileName));
        sb.append("&fs=").append(fileSize);
        sb.append("&ts=").append(transferredSize);
        sb.append("&tt=").append(transferType);
        sb.append("&host=").append(serverHost);
        sb.append("&tcp=").append(serverTcpPort);
        sb.append("&udp=").append(serverUdpPort);
        sb.append("&vc=").append(verificationCode);
        sb.append("&exp=").append(expireTime);
        return sb.toString();
    }

    public static RelayToken parseQRContent(String qrContent) {
        if (qrContent == null || !qrContent.startsWith("fshare://relay?")) {
            return null;
        }
        
        RelayToken token = new RelayToken();
        String queryString = qrContent.substring("fshare://relay?".length());
        String[] params = queryString.split("&");
        
        for (String param : params) {
            String[] keyValue = param.split("=", 2);
            if (keyValue.length == 2) {
                String key = keyValue[0];
                String value = decodeURL(keyValue[1]);
                
                switch (key) {
                    case "token":
                        token.setTokenId(value);
                        break;
                    case "uid":
                        token.setUserId(value);
                        break;
                    case "sid":
                        token.setSessionId(value);
                        break;
                    case "fid":
                        token.setFileId(value);
                        break;
                    case "fn":
                        token.setFileName(value);
                        break;
                    case "fs":
                        token.setFileSize(parseLong(value));
                        break;
                    case "ts":
                        token.setTransferredSize(parseLong(value));
                        break;
                    case "tt":
                        try {
                            token.setTransferType(TransferType.valueOf(value));
                        } catch (IllegalArgumentException e) {
                            token.setTransferType(TransferType.UPLOAD);
                        }
                        break;
                    case "host":
                        token.setServerHost(value);
                        break;
                    case "tcp":
                        token.setServerTcpPort(parseInt(value));
                        break;
                    case "udp":
                        token.setServerUdpPort(parseInt(value));
                        break;
                    case "vc":
                        token.setVerificationCode(value);
                        break;
                    case "exp":
                        token.setExpireTime(parseLong(value));
                        break;
                }
            }
        }
        
        return token;
    }

    private static String encodeURL(String s) {
        if (s == null) return "";
        try {
            return java.net.URLEncoder.encode(s, "UTF-8");
        } catch (Exception e) {
            return s;
        }
    }

    private static String decodeURL(String s) {
        if (s == null) return "";
        try {
            return java.net.URLDecoder.decode(s, "UTF-8");
        } catch (Exception e) {
            return s;
        }
    }

    private static long parseLong(String s) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static int parseInt(String s) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    public boolean isExpired() {
        return System.currentTimeMillis() > expireTime;
    }

    public boolean isValid() {
        return status != RelayStatus.EXPIRED && 
               status != RelayStatus.CANCELLED && 
               status != RelayStatus.COMPLETED &&
               !isExpired();
    }

    public String getTokenId() {
        return tokenId;
    }

    public void setTokenId(String tokenId) {
        this.tokenId = tokenId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public String getFileId() {
        return fileId;
    }

    public void setFileId(String fileId) {
        this.fileId = fileId;
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public long getFileSize() {
        return fileSize;
    }

    public void setFileSize(long fileSize) {
        this.fileSize = fileSize;
    }

    public long getTransferredSize() {
        return transferredSize;
    }

    public void setTransferredSize(long transferredSize) {
        this.transferredSize = transferredSize;
    }

    public TransferType getTransferType() {
        return transferType;
    }

    public void setTransferType(TransferType transferType) {
        this.transferType = transferType;
    }

    public String getSourceDevice() {
        return sourceDevice;
    }

    public void setSourceDevice(String sourceDevice) {
        this.sourceDevice = sourceDevice;
    }

    public String getSourceDeviceType() {
        return sourceDeviceType;
    }

    public void setSourceDeviceType(String sourceDeviceType) {
        this.sourceDeviceType = sourceDeviceType;
    }

    public String getTargetDevice() {
        return targetDevice;
    }

    public void setTargetDevice(String targetDevice) {
        this.targetDevice = targetDevice;
    }

    public String getTargetDeviceType() {
        return targetDeviceType;
    }

    public void setTargetDeviceType(String targetDeviceType) {
        this.targetDeviceType = targetDeviceType;
    }

    public String getServerHost() {
        return serverHost;
    }

    public void setServerHost(String serverHost) {
        this.serverHost = serverHost;
    }

    public int getServerTcpPort() {
        return serverTcpPort;
    }

    public void setServerTcpPort(int serverTcpPort) {
        this.serverTcpPort = serverTcpPort;
    }

    public int getServerUdpPort() {
        return serverUdpPort;
    }

    public void setServerUdpPort(int serverUdpPort) {
        this.serverUdpPort = serverUdpPort;
    }

    public long getCreateTime() {
        return createTime;
    }

    public void setCreateTime(long createTime) {
        this.createTime = createTime;
    }

    public long getExpireTime() {
        return expireTime;
    }

    public void setExpireTime(long expireTime) {
        this.expireTime = expireTime;
    }

    public long getClaimedTime() {
        return claimedTime;
    }

    public void setClaimedTime(long claimedTime) {
        this.claimedTime = claimedTime;
    }

    public RelayStatus getStatus() {
        return status;
    }

    public void setStatus(RelayStatus status) {
        this.status = status;
    }

    public String getVerificationCode() {
        return verificationCode;
    }

    public void setVerificationCode(String verificationCode) {
        this.verificationCode = verificationCode;
    }

    public String getEncryptedData() {
        return encryptedData;
    }

    public void setEncryptedData(String encryptedData) {
        this.encryptedData = encryptedData;
    }

    public String getSignature() {
        return signature;
    }

    public void setSignature(String signature) {
        this.signature = signature;
    }
}
