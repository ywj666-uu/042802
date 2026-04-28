package com.distributed.client;

import com.distributed.client.config.NettyClientConfig;
import com.distributed.client.service.ClientService;
import com.distributed.client.service.FileTransferManager;
import com.distributed.common.model.*;

import java.io.File;
import java.util.List;
import java.util.Scanner;

public class ClientMain {
    private static ClientService clientService;
    private static NettyClientConfig config;
    private static Scanner scanner = new Scanner(System.in);
    private static boolean running = true;

    public static void main(String[] args) {
        try {
            System.out.println("==============================================");
            System.out.println("  分布式文件共享系统 - 客户端 (Netty架构)");
            System.out.println("==============================================");
            System.out.println();

            config = new NettyClientConfig();
            clientService = new ClientService(config);

            clientService.addTransferProgressListener(new FileTransferManager.TransferProgressListener() {
                @Override
                public void onProgress(String transferId, String fileName, TransferType type,
                                       int progress, long transferredSize, TransferStatus status, String error) {
                    System.out.printf("\r%s: %s - %d%% (%s) [%s]     ",
                        type.getDescription(), fileName, progress, 
                        formatSize(transferredSize), status.getDescription());
                    
                    if (status == TransferStatus.COMPLETED) {
                        System.out.println();
                        System.out.println("传输完成: " + fileName);
                    } else if (status == TransferStatus.FAILED) {
                        System.out.println();
                        System.out.println("传输失败: " + (error != null ? error : "未知错误"));
                    }
                }
            });

            System.out.print("请输入服务器地址 (默认 localhost): ");
            String host = scanner.nextLine().trim();
            if (!host.isEmpty()) {
                config.setServerHost(host);
            }

            System.out.print("请输入服务器端口 (默认 8888): ");
            String portStr = scanner.nextLine().trim();
            if (!portStr.isEmpty()) {
                try {
                    config.setServerTcpPort(Integer.parseInt(portStr));
                } catch (NumberFormatException e) {
                }
            }

            System.out.println("正在连接服务器...");
            if (clientService.connect()) {
                System.out.println("连接成功!");
                System.out.println();
                showLoginMenu();
            } else {
                System.out.println("连接失败!");
                System.exit(1);
            }

        } catch (Exception e) {
            System.err.println("客户端启动失败: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void showLoginMenu() {
        while (!clientService.isLoggedIn() && running) {
            System.out.println();
            System.out.println("1. 登录");
            System.out.println("2. 注册");
            System.out.println("3. 退出");
            System.out.print("请选择: ");

            String choice = scanner.nextLine().trim();

            switch (choice) {
                case "1":
                    login();
                    break;
                case "2":
                    register();
                    break;
                case "3":
                    exit();
                    break;
                default:
                    System.out.println("无效选择!");
            }
        }

        if (clientService.isLoggedIn()) {
            showMainMenu();
        }
    }

    private static void login() {
        try {
            System.out.print("用户名: ");
            String username = scanner.nextLine().trim();
            System.out.print("密码: ");
            String password = scanner.nextLine().trim();

            User user = clientService.login(username, password);
            System.out.println("登录成功! 欢迎, " + user.getUsername() + " (" + user.getRole().getDescription() + ")");
            
        } catch (Exception e) {
            System.out.println("登录失败: " + e.getMessage());
        }
    }

    private static void register() {
        try {
            System.out.print("用户名: ");
            String username = scanner.nextLine().trim();
            System.out.print("密码: ");
            String password = scanner.nextLine().trim();
            System.out.print("确认密码: ");
            String confirmPassword = scanner.nextLine().trim();

            if (!password.equals(confirmPassword)) {
                System.out.println("两次密码输入不一致!");
                return;
            }

            if (clientService.isLoggedIn() && clientService.getCurrentUser().isAdmin()) {
                System.out.print("用户角色 (1.普通用户 2.管理员): ");
                String roleChoice = scanner.nextLine().trim();
                UserRole role = "2".equals(roleChoice) ? UserRole.ADMIN : UserRole.NORMAL;
                clientService.createUser(username, password, role);
            }

            System.out.println("注册成功! 请登录.");
            
        } catch (Exception e) {
            System.out.println("注册失败: " + e.getMessage());
        }
    }

    private static void showMainMenu() {
        while (clientService.isLoggedIn() && running) {
            System.out.println();
            System.out.println("========== 主菜单 ==========");
            System.out.println("1. 查看文件列表");
            System.out.println("2. 上传文件");
            System.out.println("3. 下载文件");
            System.out.println("4. 删除文件");
            System.out.println("5. 重命名文件");
            System.out.println("6. 搜索文件");
            System.out.println("7. 创建分享链接");
            System.out.println("8. 查看磁盘配额");
            System.out.println("9. 查看操作日志");
            if (clientService.getCurrentUser().isAdmin()) {
                System.out.println("10. 用户管理");
            }
            System.out.println("0. 退出登录");
            System.out.print("请选择: ");

            String choice = scanner.nextLine().trim();

            try {
                switch (choice) {
                    case "1":
                        listFiles();
                        break;
                    case "2":
                        uploadFile();
                        break;
                    case "3":
                        downloadFile();
                        break;
                    case "4":
                        deleteFile();
                        break;
                    case "5":
                        renameFile();
                        break;
                    case "6":
                        searchFiles();
                        break;
                    case "7":
                        createShareLink();
                        break;
                    case "8":
                        showQuota();
                        break;
                    case "9":
                        showLogs();
                        break;
                    case "10":
                        if (clientService.getCurrentUser().isAdmin()) {
                            showUserManagement();
                        } else {
                            System.out.println("无效选择!");
                        }
                        break;
                    case "0":
                        clientService.logout();
                        System.out.println("已退出登录");
                        break;
                    default:
                        System.out.println("无效选择!");
                }
            } catch (Exception e) {
                System.out.println("操作失败: " + e.getMessage());
            }
        }

        if (!clientService.isLoggedIn() && running) {
            showLoginMenu();
        }
    }

    private static void listFiles() throws Exception {
        List<FileMetadata> files = clientService.getFileList();
        
        System.out.println();
        System.out.println("文件列表:");
        System.out.println("------------------------------------------------------------------------------------");
        System.out.printf("%-5s %-25s %-10s %-15s %-20s%n", 
            "序号", "文件名", "大小", "分类", "创建时间");
        System.out.println("------------------------------------------------------------------------------------");
        
        for (int i = 0; i < files.size(); i++) {
            FileMetadata file = files.get(i);
            System.out.printf("%-5d %-25s %-10s %-15s %-20s%n",
                i + 1,
                (file.getFileName().length() > 23 ? file.getFileName().substring(0, 23) + "..." : file.getFileName()),
                file.getFormattedFileSize(),
                file.getCategory().getDescription(),
                file.getCreateTime().toLocalDate().toString()
            );
        }
        System.out.println("------------------------------------------------------------------------------------");
    }

    private static void uploadFile() throws Exception {
        System.out.print("请输入要上传的文件路径: ");
        String filePath = scanner.nextLine().trim();
        
        File file = new File(filePath);
        if (!file.exists() || !file.isFile()) {
            System.out.println("文件不存在!");
            return;
        }

        System.out.println("开始上传: " + file.getName());
        String transferId = clientService.uploadFile(file);
        System.out.println("上传任务已启动: " + transferId);
    }

    private static void downloadFile() throws Exception {
        List<FileMetadata> files = clientService.getFileList();
        
        if (files.isEmpty()) {
            System.out.println("没有可下载的文件");
            return;
        }

        listFiles();
        System.out.print("请选择要下载的文件序号: ");
        int index = Integer.parseInt(scanner.nextLine().trim()) - 1;

        if (index < 0 || index >= files.size()) {
            System.out.println("无效的序号!");
            return;
        }

        FileMetadata file = files.get(index);
        System.out.println("开始下载: " + file.getFileName());
        String transferId = clientService.downloadFile(file);
        System.out.println("下载任务已启动: " + transferId);
    }

    private static void deleteFile() throws Exception {
        List<FileMetadata> files = clientService.getFileList();
        
        if (files.isEmpty()) {
            System.out.println("没有文件");
            return;
        }

        listFiles();
        System.out.print("请选择要删除的文件序号: ");
        int index = Integer.parseInt(scanner.nextLine().trim()) - 1;

        if (index < 0 || index >= files.size()) {
            System.out.println("无效的序号!");
            return;
        }

        FileMetadata file = files.get(index);
        System.out.print("确认删除文件 '" + file.getFileName() + "'? (y/n): ");
        String confirm = scanner.nextLine().trim().toLowerCase();

        if ("y".equals(confirm) || "yes".equals(confirm)) {
            clientService.deleteFile(file.getFileId());
            System.out.println("文件已删除");
        } else {
            System.out.println("已取消");
        }
    }

    private static void renameFile() throws Exception {
        List<FileMetadata> files = clientService.getFileList();
        
        if (files.isEmpty()) {
            System.out.println("没有文件");
            return;
        }

        listFiles();
        System.out.print("请选择要重命名的文件序号: ");
        int index = Integer.parseInt(scanner.nextLine().trim()) - 1;

        if (index < 0 || index >= files.size()) {
            System.out.println("无效的序号!");
            return;
        }

        FileMetadata file = files.get(index);
        System.out.println("当前文件名: " + file.getFileName());
        System.out.print("请输入新文件名: ");
        String newName = scanner.nextLine().trim();

        if (newName.isEmpty()) {
            System.out.println("文件名不能为空!");
            return;
        }

        clientService.renameFile(file.getFileId(), newName);
        System.out.println("文件已重命名");
    }

    private static void searchFiles() throws Exception {
        System.out.println("1. 按关键字搜索");
        System.out.println("2. 按分类搜索");
        System.out.print("请选择: ");
        String choice = scanner.nextLine().trim();

        List<FileMetadata> results;

        if ("1".equals(choice)) {
            System.out.print("请输入搜索关键字: ");
            String keyword = scanner.nextLine().trim();
            results = clientService.searchFiles(keyword);
        } else if ("2".equals(choice)) {
            System.out.println("文件分类:");
            FileCategory[] categories = FileCategory.values();
            for (int i = 0; i < categories.length; i++) {
                System.out.println((i + 1) + ". " + categories[i].getDescription());
            }
            System.out.print("请选择分类: ");
            int index = Integer.parseInt(scanner.nextLine().trim()) - 1;
            
            if (index < 0 || index >= categories.length) {
                System.out.println("无效的分类!");
                return;
            }
            
            results = clientService.searchFilesByCategory(categories[index]);
        } else {
            System.out.println("无效选择!");
            return;
        }

        if (results.isEmpty()) {
            System.out.println("没有找到匹配的文件");
            return;
        }

        System.out.println();
        System.out.println("搜索结果 (" + results.size() + " 个文件):");
        System.out.println("------------------------------------------------------------------------------------");
        System.out.printf("%-5s %-25s %-10s %-15s%n", "序号", "文件名", "大小", "分类");
        System.out.println("------------------------------------------------------------------------------------");
        
        for (int i = 0; i < results.size(); i++) {
            FileMetadata file = results.get(i);
            System.out.printf("%-5d %-25s %-10s %-15s%n",
                i + 1,
                (file.getFileName().length() > 23 ? file.getFileName().substring(0, 23) + "..." : file.getFileName()),
                file.getFormattedFileSize(),
                file.getCategory().getDescription()
            );
        }
        System.out.println("------------------------------------------------------------------------------------");
    }

    private static void createShareLink() throws Exception {
        List<FileMetadata> files = clientService.getFileList();
        
        if (files.isEmpty()) {
            System.out.println("没有文件");
            return;
        }

        listFiles();
        System.out.print("请选择要分享的文件序号: ");
        int index = Integer.parseInt(scanner.nextLine().trim()) - 1;

        if (index < 0 || index >= files.size()) {
            System.out.println("无效的序号!");
            return;
        }

        FileMetadata file = files.get(index);
        
        System.out.print("最大下载次数 (0表示不限制): ");
        int maxDownloads = Integer.parseInt(scanner.nextLine().trim());

        ShareLink link = clientService.createShareLink(file.getFileId(), maxDownloads);
        
        System.out.println();
        System.out.println("分享链接已创建:");
        System.out.println("  分享码: " + link.getShareCode());
        System.out.println("  创建时间: " + link.getCreateTime());
        if (link.getExpireTime() != null) {
            System.out.println("  过期时间: " + link.getExpireTime());
        }
        System.out.println("  已下载次数: " + link.getDownloadCount());
        if (link.getMaxDownloads() > 0) {
            System.out.println("  最大下载次数: " + link.getMaxDownloads());
        }
    }

    private static void showQuota() throws Exception {
        DiskQuota quota = clientService.getDiskQuota();
        long usedSpace = clientService.getUsedSpace();
        
        System.out.println();
        System.out.println("磁盘配额信息:");
        System.out.println("  总配额: " + formatSize(quota.getTotalQuota()));
        System.out.println("  已使用: " + formatSize(usedSpace));
        System.out.println("  可用: " + formatSize(quota.getTotalQuota() - usedSpace));
        
        double percentage = (usedSpace * 100.0) / quota.getTotalQuota();
        System.out.println("  使用率: " + String.format("%.2f%%", percentage));
        
        int barWidth = 40;
        int usedBars = (int) (percentage * barWidth / 100);
        StringBuilder bar = new StringBuilder();
        for (int i = 0; i < barWidth; i++) {
            bar.append(i < usedBars ? "█" : "░");
        }
        System.out.println("  [" + bar + "]");
    }

    private static void showLogs() throws Exception {
        List<OperationLog> logs = clientService.getOperationLogs();
        
        if (logs.isEmpty()) {
            System.out.println("没有操作日志");
            return;
        }

        System.out.println();
        System.out.println("操作日志 (显示最近20条):");
        System.out.println("--------------------------------------------------------------------------------------------------------");
        System.out.printf("%-20s %-15s %-8s %-40s%n", "时间", "操作类型", "状态", "描述");
        System.out.println("--------------------------------------------------------------------------------------------------------");
        
        int start = Math.max(0, logs.size() - 20);
        for (int i = start; i < logs.size(); i++) {
            OperationLog log = logs.get(i);
            System.out.printf("%-20s %-15s %-8s %-40s%n",
                log.getOperationTime().toLocalTime().toString(),
                log.getOperationType().getDescription(),
                log.isSuccess() ? "成功" : "失败",
                (log.getDescription() != null && log.getDescription().length() > 38 ? 
                    log.getDescription().substring(0, 38) + "..." : log.getDescription())
            );
        }
        System.out.println("--------------------------------------------------------------------------------------------------------");
    }

    private static void showUserManagement() throws Exception {
        while (true) {
            System.out.println();
            System.out.println("========== 用户管理 ==========");
            System.out.println("1. 查看所有用户");
            System.out.println("2. 创建用户");
            System.out.println("3. 删除用户");
            System.out.println("4. 修改磁盘配额");
            System.out.println("0. 返回主菜单");
            System.out.print("请选择: ");

            String choice = scanner.nextLine().trim();

            switch (choice) {
                case "1":
                    listUsers();
                    break;
                case "2":
                    createUser();
                    break;
                case "3":
                    deleteUser();
                    break;
                case "4":
                    modifyQuota();
                    break;
                case "0":
                    return;
                default:
                    System.out.println("无效选择!");
            }
        }
    }

    private static void listUsers() throws Exception {
        List<User> users = clientService.getUserList();
        
        System.out.println();
        System.out.println("用户列表:");
        System.out.println("------------------------------------------------------------------------------------");
        System.out.printf("%-5s %-20s %-15s %-15s%n", "序号", "用户名", "角色", "状态");
        System.out.println("------------------------------------------------------------------------------------");
        
        for (int i = 0; i < users.size(); i++) {
            User user = users.get(i);
            System.out.printf("%-5d %-20s %-15s %-15s%n",
                i + 1,
                user.getUsername(),
                user.getRole().getDescription(),
                user.isActive() ? "活跃" : "禁用"
            );
        }
        System.out.println("------------------------------------------------------------------------------------");
    }

    private static void createUser() {
        register();
    }

    private static void deleteUser() throws Exception {
        List<User> users = clientService.getUserList();
        listUsers();
        
        System.out.print("请选择要删除的用户序号: ");
        int index = Integer.parseInt(scanner.nextLine().trim()) - 1;

        if (index < 0 || index >= users.size()) {
            System.out.println("无效的序号!");
            return;
        }

        User user = users.get(index);
        
        if (user.getUserId().equals(clientService.getCurrentUser().getUserId())) {
            System.out.println("不能删除自己的账户!");
            return;
        }

        System.out.print("确认删除用户 '" + user.getUsername() + "'? (y/n): ");
        String confirm = scanner.nextLine().trim().toLowerCase();

        if ("y".equals(confirm) || "yes".equals(confirm)) {
            clientService.deleteUser(user.getUserId());
            System.out.println("用户已删除");
        } else {
            System.out.println("已取消");
        }
    }

    private static void modifyQuota() throws Exception {
        List<User> users = clientService.getUserList();
        listUsers();
        
        System.out.print("请选择要修改配额的用户序号: ");
        int index = Integer.parseInt(scanner.nextLine().trim()) - 1;

        if (index < 0 || index >= users.size()) {
            System.out.println("无效的序号!");
            return;
        }

        User user = users.get(index);
        
        System.out.print("请输入新的磁盘配额 (单位: GB, 输入 0 表示不限制): ");
        double quotaGB = Double.parseDouble(scanner.nextLine().trim());
        
        long quotaBytes;
        if (quotaGB <= 0) {
            quotaBytes = 1000L * 1024 * 1024 * 1024;
        } else {
            quotaBytes = (long) (quotaGB * 1024 * 1024 * 1024);
        }

        clientService.modifyDiskQuota(user.getUserId(), quotaBytes);
        System.out.println("配额已更新");
    }

    private static void exit() {
        running = false;
        if (clientService != null) {
            clientService.disconnect();
        }
        System.out.println("再见!");
        System.exit(0);
    }

    private static String formatSize(long size) {
        if (size < 1024) {
            return size + " B";
        } else if (size < 1024 * 1024) {
            return String.format("%.2f KB", size / 1024.0);
        } else if (size < 1024 * 1024 * 1024) {
            return String.format("%.2f MB", size / (1024.0 * 1024.0));
        } else {
            return String.format("%.2f GB", size / (1024.0 * 1024.0 * 1024.0));
        }
    }
}
