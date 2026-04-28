package com.distributed.server.network;

import com.distributed.server.config.ServerConfig;
import com.distributed.server.service.*;
import com.distributed.server.storage.DataStorageManager;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public class TcpServer {
    private final int port;
    private final int maxConnections;
    private final ExecutorService threadPool;
    private final AtomicBoolean isRunning;
    private ServerSocket serverSocket;
    
    private final DataStorageManager storageManager;
    private final AuthService authService;
    private final FileService fileService;
    private final QuotaService quotaService;
    private final LogService logService;
    private final ServerConfig config;

    public TcpServer(ServerConfig config, DataStorageManager storageManager, 
                     AuthService authService, FileService fileService,
                     QuotaService quotaService, LogService logService) {
        this.port = config.getTcpPort();
        this.maxConnections = config.getMaxConcurrentUsers();
        this.threadPool = Executors.newFixedThreadPool(maxConnections);
        this.isRunning = new AtomicBoolean(false);
        
        this.config = config;
        this.storageManager = storageManager;
        this.authService = authService;
        this.fileService = fileService;
        this.quotaService = quotaService;
        this.logService = logService;
    }

    public void start() throws IOException {
        if (isRunning.get()) {
            return;
        }

        serverSocket = new ServerSocket(port);
        isRunning.set(true);
        System.out.println("TCP服务器已启动，监听端口: " + port);
        System.out.println("最大并发连接数: " + maxConnections);

        new Thread(() -> {
            while (isRunning.get()) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    System.out.println("新客户端连接: " + clientSocket.getInetAddress().getHostAddress());
                    
                    ClientHandler handler = new ClientHandler(
                        clientSocket, config, storageManager, 
                        authService, fileService, quotaService, logService
                    );
                    threadPool.execute(handler);
                    
                } catch (IOException e) {
                    if (isRunning.get()) {
                        System.err.println("接受客户端连接失败: " + e.getMessage());
                    }
                }
            }
        }).start();
    }

    public void stop() {
        isRunning.set(false);
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException e) {
            System.err.println("关闭服务器Socket失败: " + e.getMessage());
        }
        threadPool.shutdown();
        System.out.println("TCP服务器已停止");
    }

    public boolean isRunning() {
        return isRunning.get();
    }
}
