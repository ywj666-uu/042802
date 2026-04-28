package com.distributed.client.network;

import com.distributed.client.config.ClientConfig;
import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.ProtocolMessage;
import com.distributed.common.util.IdGenerator;

import java.io.*;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class TcpClient {
    private final String serverHost;
    private final int serverPort;
    private final int timeout;
    
    private Socket socket;
    private ObjectOutputStream out;
    private ObjectInputStream in;
    private boolean connected;
    
    private final ExecutorService executorService;

    public TcpClient(ClientConfig config) {
        this.serverHost = config.getServerHost();
        this.serverPort = config.getServerPort();
        this.timeout = config.getConnectionTimeout();
        this.executorService = Executors.newSingleThreadExecutor();
        this.connected = false;
    }

    public boolean connect() throws IOException {
        try {
            socket = new Socket(serverHost, serverPort);
            socket.setSoTimeout(timeout);
            
            out = new ObjectOutputStream(socket.getOutputStream());
            in = new ObjectInputStream(socket.getInputStream());
            
            connected = true;
            return true;
        } catch (IOException e) {
            throw new IOException("连接服务器失败: " + e.getMessage(), e);
        }
    }

    public void disconnect() {
        connected = false;
        try {
            if (in != null) in.close();
            if (out != null) out.close();
            if (socket != null && !socket.isClosed()) {
                socket.close();
            }
        } catch (IOException e) {
            System.err.println("断开连接时出错: " + e.getMessage());
        }
        executorService.shutdown();
    }

    public ProtocolMessage sendMessage(MessageType type, java.util.Map<String, Object> params, Object data) throws IOException {
        if (!connected) {
            throw new IOException("未连接到服务器");
        }

        ProtocolMessage request = new ProtocolMessage(type);
        request.setRequestId(IdGenerator.generateShortId());
        request.setParameters(params);
        request.setData(data);

        synchronized (this) {
            try {
                out.writeObject(request);
                out.flush();
                
                Object response = in.readObject();
                if (response instanceof ProtocolMessage) {
                    return (ProtocolMessage) response;
                } else {
                    throw new IOException("收到无效的响应类型");
                }
            } catch (ClassNotFoundException e) {
                throw new IOException("反序列化响应失败: " + e.getMessage(), e);
            } catch (SocketTimeoutException e) {
                throw new IOException("请求超时", e);
            }
        }
    }

    public ProtocolMessage sendMessageAsync(MessageType type, java.util.Map<String, Object> params, Object data) {
        Future<ProtocolMessage> future = executorService.submit(() -> 
            sendMessage(type, params, data)
        );
        
        try {
            return future.get();
        } catch (Exception e) {
            ProtocolMessage error = new ProtocolMessage(MessageType.ERROR);
            error.setSuccess(false);
            error.setErrorMessage(e.getMessage());
            return error;
        }
    }

    public boolean isConnected() {
        return connected && socket != null && !socket.isClosed();
    }

    public boolean ping() {
        try {
            ProtocolMessage response = sendMessage(MessageType.PING, null, null);
            return response.isSuccess();
        } catch (IOException e) {
            return false;
        }
    }
}
