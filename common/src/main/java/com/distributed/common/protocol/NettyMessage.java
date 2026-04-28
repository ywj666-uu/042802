package com.distributed.common.protocol;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class NettyMessage implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private int magicNumber = 0xCAFEBABE;
    private int version = 1;
    private MessageType type;
    private int sequence;
    private Map<String, Object> headers = new HashMap<>();
    private Object body;

    public NettyMessage() {
    }

    public NettyMessage(MessageType type) {
        this.type = type;
    }

    public int getMagicNumber() {
        return magicNumber;
    }

    public void setMagicNumber(int magicNumber) {
        this.magicNumber = magicNumber;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }

    public MessageType getType() {
        return type;
    }

    public void setType(MessageType type) {
        this.type = type;
    }

    public int getSequence() {
        return sequence;
    }

    public void setSequence(int sequence) {
        this.sequence = sequence;
    }

    public Map<String, Object> getHeaders() {
        return headers;
    }

    public void setHeaders(Map<String, Object> headers) {
        this.headers = headers;
    }

    public void addHeader(String key, Object value) {
        this.headers.put(key, value);
    }

    public Object getHeader(String key) {
        return this.headers.get(key);
    }

    public <T> T getHeader(String key, Class<T> clazz) {
        Object value = headers.get(key);
        if (value != null && clazz.isInstance(value)) {
            return clazz.cast(value);
        }
        return null;
    }

    public Object getBody() {
        return body;
    }

    public void setBody(Object body) {
        this.body = body;
    }

    public String getUserId() {
        return getHeader("userId", String.class);
    }

    public void setUserId(String userId) {
        addHeader("userId", userId);
    }

    public boolean isSuccess() {
        Boolean success = getHeader("success", Boolean.class);
        return success != null && success;
    }

    public void setSuccess(boolean success) {
        addHeader("success", success);
    }

    public String getErrorMessage() {
        return getHeader("errorMessage", String.class);
    }

    public void setErrorMessage(String errorMessage) {
        addHeader("errorMessage", errorMessage);
    }

    public static NettyMessage createResponse(NettyMessage request, boolean success, Object body) {
        NettyMessage response = new NettyMessage(request.getType());
        response.setSequence(request.getSequence());
        response.setSuccess(success);
        response.setBody(body);
        return response;
    }

    public static NettyMessage createErrorResponse(NettyMessage request, String errorMessage) {
        NettyMessage response = new NettyMessage(request.getType());
        response.setSequence(request.getSequence());
        response.setSuccess(false);
        response.setErrorMessage(errorMessage);
        return response;
    }
}
