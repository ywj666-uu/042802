package com.distributed.server;

import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.manager.ChannelManager;
import com.distributed.server.manager.TransactionTemplate;
import com.distributed.server.network.NettyTcpServer;
import com.distributed.server.network.UdpTransferService;
import com.distributed.server.service.*;
import com.distributed.server.storage.DataSourceManager;
import com.distributed.server.storage.FileStorageService;
import com.distributed.server.storage.dao.*;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.util.Scanner;
import java.util.concurrent.CountDownLatch;

public class ServerMain {
    private static final Logger logger = LogManager.getLogger(ServerMain.class);
    
    private static NettyTcpServer tcpServer;
    private static UdpTransferService udpTransferService;
    private static FileStorageService fileStorageService;
    private static EdgeCacheService edgeCacheService;
    private static NettyServerConfig config;
    private static DataSourceManager dataSourceManager;
    private static TransactionTemplate transactionTemplate;
    private static final CountDownLatch shutdownLatch = new CountDownLatch(1);
    private static volatile boolean running = true;

    public static void main(String[] args) {
        try {
            System.out.println("==============================================");
            System.out.println("  分布式文件共享系统 v2.0 - 服务器端");
            System.out.println("  (Netty架构 + SQLite存储 + UDP分块传输)");
            System.out.println("  (架构解耦: FileStorageService + 可靠UDP协议)");
            System.out.println("==============================================");
            System.out.println();

            config = new NettyServerConfig();
            
            createDirectories();

            dataSourceManager = DataSourceManager.getInstance();
            transactionTemplate = new TransactionTemplate(dataSourceManager);
            
            fileStorageService = FileStorageService.initialize(
                config.getFileStorageDirectory(),
                config.getBlockSize(),
                100,
                30
            );
            logger.info("FileStorageService 已初始化，缓存容量: 100项，TTL: 30分钟");
            
            edgeCacheService = new EdgeCacheService(fileStorageService);
            logger.info("EdgeCacheService 已初始化");
            
            UserDao userDao = new UserDao(dataSourceManager);
            FileDao fileDao = new FileDao(dataSourceManager);
            PermissionDao permissionDao = new PermissionDao(dataSourceManager);
            ShareLinkDao shareLinkDao = new ShareLinkDao(dataSourceManager);
            DiskQuotaDao quotaDao = new DiskQuotaDao(dataSourceManager);
            OperationLogDao logDao = new OperationLogDao(dataSourceManager);
            TransferSessionDao transferSessionDao = new TransferSessionDao(dataSourceManager);

            AuthService authService = new AuthService(userDao, quotaDao, logDao, config);
            FileService fileService = new FileService(
                fileDao, permissionDao, shareLinkDao, logDao, 
                quotaDao, transactionTemplate, config.getFileStorageDirectory()
            );
            QuotaService quotaService = new QuotaService(quotaDao, logDao);
            LogService logService = new LogService(logDao);
            
            udpTransferService = new UdpTransferService(config, fileService, transferSessionDao, fileStorageService);
            udpTransferService.start();

            tcpServer = new NettyTcpServer(
                config, authService, fileService, quotaService, logService, udpTransferService
            );
            tcpServer.start();

            System.out.println();
            System.out.println("服务器已成功启动!");
            System.out.println("TCP端口: " + config.getTcpPort());
            System.out.println("UDP端口: " + config.getUdpPort());
            System.out.println("数据目录: " + config.getDataDirectory());
            System.out.println("Boss线程数: " + config.getBossThreads());
            System.out.println("Worker线程数: " + config.getWorkerThreads());
            System.out.println("UDP线程数: " + config.getUdpThreads());
            System.out.println();
            System.out.println("输入 'help' 查看可用命令");
            System.out.println();

            addShutdownHook();
            
            startCommandListener();

        } catch (Exception e) {
            logger.error("服务器启动失败", e);
            System.err.println("服务器启动失败: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void createDirectories() {
        new File(config.getDataDirectory()).mkdirs();
        new File(config.getFileStorageDirectory()).mkdirs();
    }

    private static void addShutdownHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n正在关闭服务器...");
            shutdown();
            shutdownLatch.countDown();
        }));
    }

    private static void startCommandListener() {
        new Thread(() -> {
            Scanner scanner = new Scanner(System.in);
            
            while (running) {
                try {
                    System.out.print("> ");
                    if (!scanner.hasNextLine()) {
                        continue;
                    }
                    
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
                        case "stop":
                        case "exit":
                        case "quit":
                            running = false;
                            shutdown();
                            System.exit(0);
                            break;
                        default:
                            System.out.println("未知命令: " + command);
                            System.out.println("输入 'help' 查看可用命令");
                    }
                    
                } catch (Exception e) {
                    logger.error("命令处理出错", e);
                }
            }
            
            scanner.close();
        }, "CommandListener").start();
    }

    private static void showHelp() {
        System.out.println();
        System.out.println("可用命令:");
        System.out.println("  help    - 显示帮助信息");
        System.out.println("  status  - 显示服务器状态");
        System.out.println("  users   - 显示所有用户");
        System.out.println("  files   - 显示所有文件");
        System.out.println("  logs    - 显示操作日志");
        System.out.println("  stop    - 停止服务器");
        System.out.println("  exit    - 退出程序");
        System.out.println();
    }

    private static void showStatus() {
        System.out.println();
        System.out.println("服务器状态:");
        System.out.println("  TCP服务器: " + (tcpServer != null && tcpServer.isRunning() ? "运行中" : "已停止"));
        System.out.println("  UDP服务器: " + (udpTransferService != null && udpTransferService.isRunning() ? "运行中" : "已停止"));
        System.out.println("  TCP端口: " + config.getTcpPort());
        System.out.println("  UDP端口: " + config.getUdpPort());
        System.out.println("  数据目录: " + config.getDataDirectory());
        System.out.println();
    }

    private static void showUsers() {
        try {
            UserDao userDao = new UserDao(dataSourceManager);
            var users = userDao.findAll();
            
            System.out.println();
            System.out.println("用户列表:");
            System.out.println("------------------------------------------------------------------");
            System.out.printf("%-20s %-15s %-15s%n", "用户名", "角色", "状态");
            System.out.println("------------------------------------------------------------------");
            
            users.forEach(user -> {
                System.out.printf("%-20s %-15s %-15s%n", 
                    user.getUsername(), 
                    user.getRole().getDescription(),
                    user.isActive() ? "活跃" : "禁用"
                );
            });
            System.out.println("------------------------------------------------------------------");
            System.out.println();
            
        } catch (Exception e) {
            logger.error("获取用户列表失败", e);
            System.err.println("获取用户列表失败: " + e.getMessage());
        }
    }

    private static void showFiles() {
        try {
            FileDao fileDao = new FileDao(dataSourceManager);
            var files = fileDao.findAll();
            
            System.out.println();
            System.out.println("文件列表:");
            System.out.println("----------------------------------------------------------------------");
            System.out.printf("%-25s %-10s %-15s%n", "文件名", "大小", "分类");
            System.out.println("----------------------------------------------------------------------");
            
            for (var file : files) {
                System.out.printf("%-25s %-10s %-15s%n", 
                    (file.getFileName().length() > 23 ? file.getFileName().substring(0, 23) + "..." : file.getFileName()),
                    file.getFormattedFileSize(),
                    file.getCategory().getDescription()
                );
            }
            System.out.println("----------------------------------------------------------------------");
            System.out.println();
            
        } catch (Exception e) {
            logger.error("获取文件列表失败", e);
            System.err.println("获取文件列表失败: " + e.getMessage());
        }
    }

    private static void showLogs() {
        try {
            OperationLogDao logDao = new OperationLogDao(dataSourceManager);
            var logs = logDao.findAll(20);
            
            System.out.println();
            System.out.println("最近操作日志 (显示最近20条):");
            System.out.println("--------------------------------------------------------------------------------");
            System.out.printf("%-20s %-15s %-8s %-30s%n", "时间", "操作类型", "状态", "描述");
            System.out.println("--------------------------------------------------------------------------------");
            
            for (var log : logs) {
                System.out.printf("%-20s %-15s %-8s %-30s%n", 
                    log.getOperationTime() != null ? log.getOperationTime().toLocalTime().toString() : "未知",
                    log.getOperationType() != null ? log.getOperationType().getDescription() : "未知",
                    log.isSuccess() ? "成功" : "失败",
                    (log.getDescription() != null && log.getDescription().length() > 28 ? 
                        log.getDescription().substring(0, 28) + "..." : 
                        (log.getDescription() != null ? log.getDescription() : "无"))
                );
            }
            System.out.println("--------------------------------------------------------------------------------");
            System.out.println();
            
        } catch (Exception e) {
            logger.error("获取操作日志失败", e);
            System.err.println("获取操作日志失败: " + e.getMessage());
        }
    }

    private static void shutdown() {
        running = false;
        
        try {
            if (tcpServer != null && tcpServer.isRunning()) {
                tcpServer.stop();
                logger.info("TCP服务器已停止");
            }
            
            if (udpTransferService != null && udpTransferService.isRunning()) {
                udpTransferService.stop();
                logger.info("UDP服务器已停止");
            }
            
            if (edgeCacheService != null) {
                edgeCacheService.shutdown();
                logger.info("边缘缓存服务已停止");
            }
            
            if (fileStorageService != null) {
                fileStorageService.shutdown();
                logger.info("文件存储服务已停止");
            }
            
            if (dataSourceManager != null) {
                dataSourceManager.close();
                logger.info("数据库连接已关闭");
            }
            
            System.out.println("服务器已正常关闭.");
            logger.info("服务器已正常关闭");
            
        } catch (Exception e) {
            logger.error("关闭服务器时出错", e);
            System.err.println("关闭服务器时出错: " + e.getMessage());
        }
    }
}
