package com.distributed.common.protocol;

import java.io.Serializable;
import java.util.Map;

public class ProtocolMessage implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private MessageType type;
    private String requestId;
    private Map<String, Object> parameters;
    private Object data;
    private boolean success;
    private String errorMessage;

    public ProtocolMessage() {
    }

    public ProtocolMessage(MessageType type) {
        this.type = type;
    }

    public MessageType getType() {
        return type;
    }

    public void setType(MessageType type) {
        this.type = type;
    }

    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public Map<String, Object> getParameters() {
        return parameters;
    }

    public void setParameters(Map<String, Object> parameters) {
        this.parameters = parameters;
    }

    public Object getData() {
        return data;
    }

    public void setData(Object data) {
        this.data = data;
    }

    public boolean isSuccess() {
        return success;
    }

    public void setSuccess(boolean success) {
        this.success = success;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }
}
