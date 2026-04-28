package com.distributed.server;

import com.distributed.server.config.ServerConfig;
import com.distributed.server.network.TcpServer;
import com.distributed.server.service.*;
import com.distributed.server.storage.DataStorageManager;

import java.io.File;
import java.util.Scanner;

public class ServerMain {
    private static TcpServer tcpServer;
    private static ServerConfig config;
    private static DataStorageManager storageManager;
    private static boolean running = true;

    public static void main(String[] args) {
        try {
            System.out.println("==============================================");
            System.out.println("  分布式文件共享系统 - 服务器端");
            System.out.println("==============================================");
            System.out.println();

            config = new ServerConfig();
            
            createDirectories();

            storageManager = DataStorageManager.getInstance(config.getDataDirectory());
            
            AuthService authService = new AuthService(storageManager, config);
            FileService fileService = new FileService(storageManager, config);
            QuotaService quotaService = new QuotaService(storageManager);
            LogService logService = new LogService(storageManager);

            tcpServer = new TcpServer(config, storageManager, authService, fileService, quotaService, logService);
            tcpServer.start();

            System.out.println();
            System.out.println("服务器已成功启动!");
            System.out.println("TCP端口: " + config.getTcpPort());
            System.out.println("UDP端口: " + config.getUdpPort());
            System.out.println("数据目录: " + config.getDataDirectory());
            System.out.println("最大并发连接: " + config.getMaxConcurrentUsers());
            System.out.println();
            System.out.println("输入 'help' 查看可用命令");
            System.out.println();

            startCommandListener();

        } catch (Exception e) {
            System.err.println("服务器启动失败: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void createDirectories() {
        new File(config.getDataDirectory()).mkdirs();
        new File(config.getFileStorageDirectory()).mkdirs();
        new File(config.getUserDataDirectory()).mkdirs();
        new File(config.getLogDirectory()).mkdirs();
    }

    private static void startCommandListener() {
        Scanner scanner = new Scanner(System.in);
        
        while (running) {
            System.out.print("> ");
            String command = scanner.nextLine().trim().toLowerCase();
            
            switch (command) {
                case "help":
                    showHelp();
                    break;
                case "status":
                    showStatus();
                    break;
                case "users":
                    showUsers();
                    break;
                case "files":
                    showFiles();
                    break;
                case "logs":
                    showLogs();
                    break;
                case "save":
                    saveData();
                    break;
                case "stop":
                case "exit":
                case "quit":
                    stopServer();
                    break;
                default:
                    System.out.println("未知命令: " + command);
                    System.out.println("输入 'help' 查看可用命令");
            }
        }
        
        scanner.close();
    }

    private static void showHelp() {
        System.out.println();
        System.out.println("可用命令:");
        System.out.println("  help    - 显示帮助信息");
        System.out.println("  status  - 显示服务器状态");
        System.out.println("  users   - 显示所有用户");
        System.out.println("  files   - 显示所有文件");
        System.out.println("  logs    - 显示操作日志");
        System.out.println("  save    - 保存所有数据");
        System.out.println("  stop    - 停止服务器");
        System.out.println("  exit    - 退出程序");
        System.out.println();
    }

    private static void showStatus() {
        System.out.println();
        System.out.println("服务器状态:");
        System.out.println("  TCP服务器: " + (tcpServer.isRunning() ? "运行中" : "已停止"));
        System.out.println("  TCP端口: " + config.getTcpPort());
        System.out.println("  数据目录: " + config.getDataDirectory());
        System.out.println("  用户数: " + storageManager.getAllUsers().size());
        System.out.println("  文件数: " + storageManager.getAllFiles().size());
        System.out.println();
    }

    private static void showUsers() {
        System.out.println();
        System.out.println("用户列表:");
        System.out.println("--------------------------------------------------");
        System.out.printf("%-20s %-15s %-15s%n", "用户名", "角色", "状态");
        System.out.println("--------------------------------------------------");
        
        storageManager.getAllUsers().forEach(user -> {
            System.out.printf("%-20s %-15s %-15s%n", 
                user.getUsername(), 
                user.getRole().getDescription(),
                user.isActive() ? "活跃" : "禁用"
            );
        });
        System.out.println("--------------------------------------------------");
        System.out.println();
    }

    private static void showFiles() {
        System.out.println();
        System.out.println("文件列表:");
        System.out.println("------------------------------------------------------------");
        System.out.printf("%-25s %-10s %-15s%n", "文件名", "大小", "分类");
        System.out.println("------------------------------------------------------------");
        
        storageManager.getAllFiles().forEach(file -> {
            System.out.printf("%-25s %-10s %-15s%n", 
                (file.getFileName().length() > 23 ? file.getFileName().substring(0, 23) + "..." : file.getFileName()),
                file.getFormattedFileSize(),
                file.getCategory().getDescription()
            );
        });
        System.out.println("------------------------------------------------------------");
        System.out.println();
    }

    private static void showLogs() {
        System.out.println();
        System.out.println("最近操作日志 (显示最近10条):");
        System.out.println("----------------------------------------------------------------------");
        System.out.printf("%-15s %-15s %-10s %-30s%n", "用户", "操作类型", "状态", "时间");
        System.out.println("----------------------------------------------------------------------");
        
        java.util.List<com.distributed.common.model.OperationLog> logs = storageManager.getAllOperationLogs();
        int start = Math.max(0, logs.size() - 10);
        
        for (int i = start; i < logs.size(); i++) {
            com.distributed.common.model.OperationLog log = logs.get(i);
            System.out.printf("%-15s %-15s %-10s %-30s%n", 
                log.getUsername() != null ? log.getUsername() : "未知",
                log.getOperationType().getDescription(),
                log.isSuccess() ? "成功" : "失败",
                log.getOperationTime().toString()
            );
        }
        System.out.println("----------------------------------------------------------------------");
        System.out.println();
    }

    private static void saveData() {
        System.out.println("正在保存数据...");
        storageManager.saveAllData();
        System.out.println("数据保存完成!");
        System.out.println();
    }

    private static void stopServer() {
        System.out.println();
        System.out.println("正在停止服务器...");
        
        running = false;
        
        if (storageManager != null) {
            storageManager.saveAllData();
        }
        
        if (tcpServer != null && tcpServer.isRunning()) {
            tcpServer.stop();
        }
        
        System.out.println("服务器已停止.");
        System.out.println("再见!");
        
        System.exit(0);
    }
}
