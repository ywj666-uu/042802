package com.distributed.client.gui;

import com.distributed.client.service.ClientService;
import com.distributed.client.service.FileTransferManager;
import com.distributed.common.model.*;

import javax.swing.*;
import javax.swing.border.EmptyBorder;
import javax.swing.border.TitledBorder;
import javax.swing.filechooser.FileNameExtensionFilter;
import javax.swing.table.DefaultTableModel;
import java.awt.*;
import java.awt.event.ActionEvent;
import java.awt.event.ActionListener;
import java.awt.event.MouseAdapter;
import java.awt.event.MouseEvent;
import java.io.File;
import java.util.List;
import java.util.*;

public class MainFrame extends JFrame {
    private ClientService clientService;
    private User currentUser;
    
    private JTable fileTable;
    private DefaultTableModel fileTableModel;
    private JTextField searchField;
    private JComboBox<String> categoryComboBox;
    private JProgressBar quotaProgressBar;
    private JLabel quotaLabel;
    private JLabel userLabel;
    private JLabel roleLabel;
    private JTabbedPane tabbedPane;
    
    private List<FileMetadata> currentFileList;
    private Map<String, TransferProgressPanel> transferPanels = new HashMap<>();
    private JPanel transferPanel;

    public MainFrame(ClientService clientService, User currentUser) {
        this.clientService = clientService;
        this.currentUser = currentUser;
        this.currentFileList = new ArrayList<>();
        
        setTitle("分布式文件共享系统 - " + currentUser.getUsername());
        setSize(1000, 700);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLocationRelativeTo(null);
        setMinimumSize(new Dimension(800, 600));
        
        initComponents();
        setupLayout();
        setupListeners();
        setupTransferListener();
        
        refreshFileList();
        refreshQuota();
    }

    private void initComponents() {
        String[] columnNames = {"文件名", "大小", "分类", "创建时间", "所有者"};
        fileTableModel = new DefaultTableModel(columnNames, 0) {
            @Override
            public boolean isCellEditable(int row, int column) {
                return false;
            }
        };
        fileTable = new JTable(fileTableModel);
        fileTable.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
        fileTable.setRowHeight(25);
        
        searchField = new JTextField(20);
        
        String[] categories = {"全部", "文档", "图片", "视频", "音频", "压缩包", "其他"};
        categoryComboBox = new JComboBox<>(categories);
        
        quotaProgressBar = new JProgressBar(0, 100);
        quotaProgressBar.setStringPainted(true);
        
        quotaLabel = new JLabel("磁盘配额: 0 GB / 0 GB");
        userLabel = new JLabel("用户: " + currentUser.getUsername());
        roleLabel = new JLabel("角色: " + currentUser.getRole().getDescription());
        
        tabbedPane = new JTabbedPane();
        
        transferPanel = new JPanel();
        transferPanel.setLayout(new BoxLayout(transferPanel, BoxLayout.Y_AXIS));
    }

    private void setupLayout() {
        setLayout(new BorderLayout(10, 10));
        
        JPanel toolbarPanel = new JPanel();
        toolbarPanel.setLayout(new BorderLayout(10, 10));
        toolbarPanel.setBorder(BorderFactory.createEmptyBorder(10, 10, 0, 10));
        
        JPanel searchPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 10, 5));
        searchPanel.setBorder(BorderFactory.createTitledBorder("搜索"));
        
        searchPanel.add(new JLabel("关键字:"));
        searchPanel.add(searchField);
        searchPanel.add(new JLabel("分类:"));
        searchPanel.add(categoryComboBox);
        
        JButton searchButton = new JButton("搜索");
        searchButton.setActionCommand("search");
        searchPanel.add(searchButton);
        
        JButton refreshButton = new JButton("刷新");
        refreshButton.setActionCommand("refresh");
        searchPanel.add(refreshButton);
        
        toolbarPanel.add(searchPanel, BorderLayout.CENTER);
        
        JPanel userPanel = new JPanel(new FlowLayout(FlowLayout.RIGHT, 10, 5));
        userPanel.setBorder(BorderFactory.createTitledBorder("用户信息"));
        userPanel.add(userLabel);
        userPanel.add(roleLabel);
        userPanel.add(new JSeparator(SwingConstants.VERTICAL));
        
        JPanel quotaInfoPanel = new JPanel(new BorderLayout(5, 0));
        quotaInfoPanel.add(quotaLabel, BorderLayout.NORTH);
        quotaInfoPanel.add(quotaProgressBar, BorderLayout.CENTER);
        userPanel.add(quotaInfoPanel);
        
        userPanel.add(new JSeparator(SwingConstants.VERTICAL));
        
        JButton logoutButton = new JButton("退出登录");
        logoutButton.setActionCommand("logout");
        userPanel.add(logoutButton);
        
        toolbarPanel.add(userPanel, BorderLayout.EAST);
        
        JPanel filePanel = new JPanel(new BorderLayout(10, 10));
        filePanel.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));
        
        JScrollPane fileScrollPane = new JScrollPane(fileTable);
        fileScrollPane.setBorder(BorderFactory.createTitledBorder("文件列表"));
        
        JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 10, 10));
        buttonPanel.setBorder(BorderFactory.createTitledBorder("操作"));
        
        JButton uploadButton = new JButton("上传文件");
        uploadButton.setActionCommand("upload");
        buttonPanel.add(uploadButton);
        
        JButton downloadButton = new JButton("下载文件");
        downloadButton.setActionCommand("download");
        buttonPanel.add(downloadButton);
        
        JButton deleteButton = new JButton("删除文件");
        deleteButton.setActionCommand("delete");
        buttonPanel.add(deleteButton);
        
        JButton renameButton = new JButton("重命名");
        renameButton.setActionCommand("rename");
        buttonPanel.add(renameButton);
        
        JButton shareButton = new JButton("创建分享");
        shareButton.setActionCommand("share");
        buttonPanel.add(shareButton);
        
        filePanel.add(fileScrollPane, BorderLayout.CENTER);
        filePanel.add(buttonPanel, BorderLayout.SOUTH);
        
        JPanel mainContentPanel = new JPanel(new BorderLayout());
        mainContentPanel.add(filePanel, BorderLayout.CENTER);
        
        JScrollPane transferScrollPane = new JScrollPane(transferPanel);
        transferScrollPane.setBorder(BorderFactory.createTitledBorder("传输进度"));
        transferScrollPane.setPreferredSize(new Dimension(0, 150));
        
        mainContentPanel.add(transferScrollPane, BorderLayout.SOUTH);
        
        if (currentUser.isAdmin()) {
            tabbedPane.addTab("文件管理", mainContentPanel);
            tabbedPane.addTab("用户管理", createUserManagementPanel());
            tabbedPane.addTab("操作日志", createLogPanel());
        } else {
            tabbedPane.addTab("文件管理", mainContentPanel);
            tabbedPane.addTab("操作日志", createLogPanel());
        }
        
        add(toolbarPanel, BorderLayout.NORTH);
        add(tabbedPane, BorderLayout.CENTER);
    }

    private JPanel createUserManagementPanel() {
        JPanel panel = new JPanel(new BorderLayout(10, 10));
        panel.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));
        
        String[] columnNames = {"用户名", "角色", "状态", "创建时间"};
        DefaultTableModel userTableModel = new DefaultTableModel(columnNames, 0) {
            @Override
            public boolean isCellEditable(int row, int column) {
                return false;
            }
        };
        JTable userTable = new JTable(userTableModel);
        userTable.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
        
        JScrollPane scrollPane = new JScrollPane(userTable);
        scrollPane.setBorder(BorderFactory.createTitledBorder("用户列表"));
        
        JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 10, 10));
        
        JButton refreshUserButton = new JButton("刷新");
        refreshUserButton.addActionListener(e -> refreshUserList(userTableModel));
        buttonPanel.add(refreshUserButton);
        
        JButton addUserButton = new JButton("添加用户");
        addUserButton.addActionListener(e -> showAddUserDialog());
        buttonPanel.add(addUserButton);
        
        JButton deleteUserButton = new JButton("删除用户");
        deleteUserButton.addActionListener(e -> {
            int selectedRow = userTable.getSelectedRow();
            if (selectedRow >= 0) {
                String username = (String) userTableModel.getValueAt(selectedRow, 0);
                if (username.equals(currentUser.getUsername())) {
                    JOptionPane.showMessageDialog(this, "不能删除自己的账户", "错误", JOptionPane.ERROR_MESSAGE);
                    return;
                }
                int confirm = JOptionPane.showConfirmDialog(this, 
                    "确定删除用户 '" + username + "'?", "确认", JOptionPane.YES_NO_OPTION);
                if (confirm == JOptionPane.YES_OPTION) {
                    try {
                        List<User> users = clientService.getUserList();
                        for (User user : users) {
                            if (user.getUsername().equals(username)) {
                                clientService.deleteUser(user.getUserId());
                                break;
                            }
                        }
                        refreshUserList(userTableModel);
                        JOptionPane.showMessageDialog(this, "用户已删除", "成功", JOptionPane.INFORMATION_MESSAGE);
                    } catch (Exception ex) {
                        JOptionPane.showMessageDialog(this, "删除失败: " + ex.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
                    }
                }
            }
        });
        buttonPanel.add(deleteUserButton);
        
        JButton modifyQuotaButton = new JButton("修改配额");
        modifyQuotaButton.addActionListener(e -> {
            int selectedRow = userTable.getSelectedRow();
            if (selectedRow >= 0) {
                String username = (String) userTableModel.getValueAt(selectedRow, 0);
                showModifyQuotaDialog(username);
            }
        });
        buttonPanel.add(modifyQuotaButton);
        
        panel.add(scrollPane, BorderLayout.CENTER);
        panel.add(buttonPanel, BorderLayout.SOUTH);
        
        refreshUserList(userTableModel);
        
        return panel;
    }

    private void refreshUserList(DefaultTableModel model) {
        model.setRowCount(0);
        try {
            List<User> users = clientService.getUserList();
            for (User user : users) {
                model.addRow(new Object[]{
                    user.getUsername(),
                    user.getRole().getDescription(),
                    user.isActive() ? "活跃" : "禁用",
                    user.getCreateTime().toLocalDate().toString()
                });
            }
        } catch (Exception e) {
            JOptionPane.showMessageDialog(this, "获取用户列表失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void showAddUserDialog() {
        JDialog dialog = new JDialog(this, "添加用户", true);
        dialog.setSize(350, 250);
        dialog.setLocationRelativeTo(this);
        
        JPanel panel = new JPanel(new GridBagLayout());
        panel.setBorder(BorderFactory.createEmptyBorder(20, 20, 20, 20));
        
        GridBagConstraints gbc = new GridBagConstraints();
        gbc.insets = new Insets(5, 5, 5, 5);
        gbc.anchor = GridBagConstraints.WEST;
        
        JTextField usernameField = new JTextField(20);
        JPasswordField passwordField = new JPasswordField(20);
        JComboBox<String> roleComboBox = new JComboBox<>(new String[]{"普通用户", "管理员"});
        
        int row = 0;
        
        gbc.gridx = 0;
        gbc.gridy = row;
        panel.add(new JLabel("用户名:"), gbc);
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        panel.add(usernameField, gbc);
        
        row++;
        gbc.fill = GridBagConstraints.NONE;
        gbc.weightx = 0;
        gbc.gridx = 0;
        gbc.gridy = row;
        panel.add(new JLabel("密码:"), gbc);
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        panel.add(passwordField, gbc);
        
        row++;
        gbc.fill = GridBagConstraints.NONE;
        gbc.weightx = 0;
        gbc.gridx = 0;
        gbc.gridy = row;
        panel.add(new JLabel("角色:"), gbc);
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        panel.add(roleComboBox, gbc);
        
        row++;
        gbc.gridy = row;
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.NONE;
        
        JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.CENTER, 10, 0));
        JButton okButton = new JButton("确定");
        JButton cancelButton = new JButton("取消");
        buttonPanel.add(okButton);
        buttonPanel.add(cancelButton);
        panel.add(buttonPanel, gbc);
        
        dialog.add(panel);
        
        okButton.addActionListener(e -> {
            String username = usernameField.getText().trim();
            String password = new String(passwordField.getPassword());
            
            if (username.isEmpty() || password.isEmpty()) {
                JOptionPane.showMessageDialog(dialog, "请填写所有字段", "提示", JOptionPane.WARNING_MESSAGE);
                return;
            }
            
            UserRole role = roleComboBox.getSelectedIndex() == 0 ? UserRole.NORMAL : UserRole.ADMIN;
            
            try {
                clientService.createUser(username, password, role);
                JOptionPane.showMessageDialog(dialog, "用户创建成功!", "成功", JOptionPane.INFORMATION_MESSAGE);
                dialog.dispose();
            } catch (Exception ex) {
                JOptionPane.showMessageDialog(dialog, "创建失败: " + ex.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
            }
        });
        
        cancelButton.addActionListener(e -> dialog.dispose());
        
        dialog.setVisible(true);
    }

    private void showModifyQuotaDialog(String username) {
        JDialog dialog = new JDialog(this, "修改磁盘配额 - " + username, true);
        dialog.setSize(350, 180);
        dialog.setLocationRelativeTo(this);
        
        JPanel panel = new JPanel(new GridBagLayout());
        panel.setBorder(BorderFactory.createEmptyBorder(20, 20, 20, 20));
        
        GridBagConstraints gbc = new GridBagConstraints();
        gbc.insets = new Insets(5, 5, 5, 5);
        gbc.anchor = GridBagConstraints.WEST;
        
        JTextField quotaField = new JTextField(10);
        quotaField.setText("10");
        
        gbc.gridx = 0;
        gbc.gridy = 0;
        panel.add(new JLabel("磁盘配额 (GB):"), gbc);
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        panel.add(quotaField, gbc);
        
        gbc.gridx = 2;
        gbc.fill = GridBagConstraints.NONE;
        panel.add(new JLabel("GB"), gbc);
        
        gbc.gridy = 1;
        gbc.gridx = 1;
        
        JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.CENTER, 10, 0));
        JButton okButton = new JButton("确定");
        JButton cancelButton = new JButton("取消");
        buttonPanel.add(okButton);
        buttonPanel.add(cancelButton);
        panel.add(buttonPanel, gbc);
        
        dialog.add(panel);
        
        okButton.addActionListener(e -> {
            try {
                double quotaGB = Double.parseDouble(quotaField.getText().trim());
                long quotaBytes = (long) (quotaGB * 1024 * 1024 * 1024);
                
                List<User> users = clientService.getUserList();
                for (User user : users) {
                    if (user.getUsername().equals(username)) {
                        clientService.modifyDiskQuota(user.getUserId(), quotaBytes);
                        break;
                    }
                }
                
                JOptionPane.showMessageDialog(dialog, "配额修改成功!", "成功", JOptionPane.INFORMATION_MESSAGE);
                refreshQuota();
                dialog.dispose();
            } catch (NumberFormatException ex) {
                JOptionPane.showMessageDialog(dialog, "请输入有效的数字", "错误", JOptionPane.ERROR_MESSAGE);
            } catch (Exception ex) {
                JOptionPane.showMessageDialog(dialog, "修改失败: " + ex.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
            }
        });
        
        cancelButton.addActionListener(e -> dialog.dispose());
        
        dialog.setVisible(true);
    }

    private JPanel createLogPanel() {
        JPanel panel = new JPanel(new BorderLayout(10, 10));
        panel.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));
        
        String[] columnNames = {"时间", "操作类型", "状态", "描述"};
        DefaultTableModel logTableModel = new DefaultTableModel(columnNames, 0) {
            @Override
            public boolean isCellEditable(int row, int column) {
                return false;
            }
        };
        JTable logTable = new JTable(logTableModel);
        
        JScrollPane scrollPane = new JScrollPane(logTable);
        scrollPane.setBorder(BorderFactory.createTitledBorder("操作日志"));
        
        JPanel filterPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 10, 5));
        filterPanel.setBorder(BorderFactory.createTitledBorder("筛选"));
        
        JComboBox<String> typeComboBox = new JComboBox<>(new String[]{"全部", "上传", "下载", "删除", "登录", "登出"});
        JComboBox<String> statusComboBox = new JComboBox<>(new String[]{"全部", "成功", "失败"});
        JButton filterButton = new JButton("筛选");
        
        filterPanel.add(new JLabel("操作类型:"));
        filterPanel.add(typeComboBox);
        filterPanel.add(new JLabel("状态:"));
        filterPanel.add(statusComboBox);
        filterPanel.add(filterButton);
        
        panel.add(filterPanel, BorderLayout.NORTH);
        panel.add(scrollPane, BorderLayout.CENTER);
        
        filterButton.addActionListener(e -> {
            String typeFilter = (String) typeComboBox.getSelectedItem();
            String statusFilter = (String) statusComboBox.getSelectedItem();
            
            String operationType = null;
            Boolean success = null;
            
            if (!"全部".equals(typeFilter)) {
                if ("上传".equals(typeFilter)) operationType = "UPLOAD_FILE";
                else if ("下载".equals(typeFilter)) operationType = "DOWNLOAD_FILE";
                else if ("删除".equals(typeFilter)) operationType = "DELETE_FILE";
                else if ("登录".equals(typeFilter)) operationType = "LOGIN";
                else if ("登出".equals(typeFilter)) operationType = "LOGOUT";
            }
            
            if (!"全部".equals(statusFilter)) {
                success = "成功".equals(statusFilter);
            }
            
            refreshLogList(logTableModel, null, operationType, success);
        });
        
        refreshLogList(logTableModel, null, null, null);
        
        return panel;
    }

    private void refreshLogList(DefaultTableModel model, String userId, String operationType, Boolean success) {
        model.setRowCount(0);
        try {
            List<OperationLog> logs = clientService.getOperationLogs(userId, operationType, success);
            for (OperationLog log : logs) {
                model.addRow(new Object[]{
                    log.getOperationTime().toString(),
                    log.getOperationType().getDescription(),
                    log.isSuccess() ? "成功" : "失败",
                    log.getDescription()
                });
            }
        } catch (Exception e) {
            JOptionPane.showMessageDialog(this, "获取日志失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void setupListeners() {
        for (Component component : ((JPanel) ((JPanel) getContentPane().getComponent(0)).getComponent(0)).getComponents()) {
            if (component instanceof JButton) {
                JButton button = (JButton) component;
                String command = button.getActionCommand();
                
                if ("search".equals(command)) {
                    button.addActionListener(e -> searchFiles());
                } else if ("refresh".equals(command)) {
                    button.addActionListener(e -> refreshFileList());
                } else if ("logout".equals(command)) {
                    button.addActionListener(e -> logout());
                }
            }
        }
        
        searchField.addActionListener(e -> searchFiles());
        
        fileTable.addMouseListener(new MouseAdapter() {
            @Override
            public void mouseClicked(MouseEvent e) {
                if (e.getClickCount() == 2) {
                    int selectedRow = fileTable.getSelectedRow();
                    if (selectedRow >= 0) {
                        downloadSelectedFile();
                    }
                }
            }
        });
    }

    private void setupTransferListener() {
        clientService.addTransferProgressListener(new FileTransferManager.TransferProgressListener() {
            @Override
            public void onProgress(String transferId, String fileName, TransferType type,
                                   int progress, long transferredSize, TransferStatus status, String error) {
                SwingUtilities.invokeLater(() -> updateTransferProgress(transferId, fileName, type, progress, transferredSize, status, error));
            }
        });
    }

    private void updateTransferProgress(String transferId, String fileName, TransferType type,
                                         int progress, long transferredSize, TransferStatus status, String error) {
        TransferProgressPanel panel = transferPanels.get(transferId);
        
        if (panel == null) {
            panel = new TransferProgressPanel(transferId, fileName, type);
            transferPanels.put(transferId, panel);
            transferPanel.add(panel);
            transferPanel.revalidate();
            transferPanel.repaint();
        }
        
        panel.updateProgress(progress, transferredSize, status, error);
        
        if (status == TransferStatus.COMPLETED || status == TransferStatus.FAILED || status == TransferStatus.CANCELLED) {
            transferPanels.remove(transferId);
        }
    }

    private void searchFiles() {
        String keyword = searchField.getText().trim();
        String category = (String) categoryComboBox.getSelectedItem();
        
        new Thread(() -> {
            try {
                List<FileMetadata> files;
                
                if ("全部".equals(category)) {
                    if (keyword.isEmpty()) {
                        files = clientService.getFileList();
                    } else {
                        files = clientService.searchFiles(keyword);
                    }
                } else {
                    FileCategory fileCategory = getCategoryFromDisplayName(category);
                    files = clientService.searchFilesByCategory(fileCategory);
                    
                    if (!keyword.isEmpty()) {
                        String finalKeyword = keyword.toLowerCase();
                        files.removeIf(f -> !f.getFileName().toLowerCase().contains(finalKeyword));
                    }
                }
                
                final List<FileMetadata> finalFiles = files;
                SwingUtilities.invokeLater(() -> updateFileTable(finalFiles));
                
            } catch (Exception e) {
                SwingUtilities.invokeLater(() -> 
                    JOptionPane.showMessageDialog(MainFrame.this, "搜索失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE)
                );
            }
        }).start();
    }

    private FileCategory getCategoryFromDisplayName(String displayName) {
        for (FileCategory category : FileCategory.values()) {
            if (category.getDescription().equals(displayName)) {
                return category;
            }
        }
        return FileCategory.OTHER;
    }

    private void refreshFileList() {
        new Thread(() -> {
            try {
                List<FileMetadata> files = clientService.getFileList();
                SwingUtilities.invokeLater(() -> updateFileTable(files));
            } catch (Exception e) {
                SwingUtilities.invokeLater(() -> 
                    JOptionPane.showMessageDialog(MainFrame.this, "刷新失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE)
                );
            }
        }).start();
    }

    private void updateFileTable(List<FileMetadata> files) {
        currentFileList = files;
        fileTableModel.setRowCount(0);
        
        for (FileMetadata file : files) {
            String ownerName = file.getOwnerId();
            if (file.getOwnerId().equals(currentUser.getUserId())) {
                ownerName = "我";
            }
            
            fileTableModel.addRow(new Object[]{
                file.getFileName(),
                file.getFormattedFileSize(),
                file.getCategory().getDescription(),
                file.getCreateTime().toLocalDate().toString(),
                ownerName
            });
        }
    }

    private void refreshQuota() {
        new Thread(() -> {
            try {
                DiskQuota quota = clientService.getDiskQuota();
                long usedSpace = clientService.getUsedSpace();
                
                SwingUtilities.invokeLater(() -> {
                    String usedStr = formatSize(usedSpace);
                    String totalStr = formatSize(quota.getTotalQuota());
                    quotaLabel.setText("磁盘配额: " + usedStr + " / " + totalStr);
                    
                    int percentage = (int) ((usedSpace * 100.0) / quota.getTotalQuota());
                    quotaProgressBar.setValue(percentage);
                    
                    if (percentage > 90) {
                        quotaProgressBar.setForeground(Color.RED);
                    } else if (percentage > 70) {
                        quotaProgressBar.setForeground(Color.ORANGE);
                    } else {
                        quotaProgressBar.setForeground(new Color(0, 128, 0));
                    }
                });
                
            } catch (Exception e) {
                System.err.println("获取配额信息失败: " + e.getMessage());
            }
        }).start();
    }

    private String formatSize(long size) {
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

    private void logout() {
        int confirm = JOptionPane.showConfirmDialog(this, 
            "确定要退出登录吗?", "确认", JOptionPane.YES_NO_OPTION);
        
        if (confirm == JOptionPane.YES_OPTION) {
            try {
                clientService.logout();
                LoginFrame loginFrame = new LoginFrame();
                loginFrame.setVisible(true);
                this.dispose();
            } catch (Exception e) {
                JOptionPane.showMessageDialog(this, "退出失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
            }
        }
    }

    private void downloadSelectedFile() {
        int selectedRow = fileTable.getSelectedRow();
        if (selectedRow < 0) {
            JOptionPane.showMessageDialog(this, "请先选择一个文件", "提示", JOptionPane.WARNING_MESSAGE);
            return;
        }
        
        FileMetadata file = currentFileList.get(selectedRow);
        
        JFileChooser fileChooser = new JFileChooser();
        fileChooser.setSelectedFile(new File(file.getFileName()));
        fileChooser.setDialogTitle("保存文件");
        
        int result = fileChooser.showSaveDialog(this);
        if (result == JFileChooser.APPROVE_OPTION) {
            File targetFile = fileChooser.getSelectedFile();
            
            new Thread(() -> {
                try {
                    clientService.downloadFile(file, targetFile);
                } catch (Exception e) {
                    SwingUtilities.invokeLater(() -> 
                        JOptionPane.showMessageDialog(MainFrame.this, "下载失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE)
                    );
                }
            }).start();
        }
    }

    private class TransferProgressPanel extends JPanel {
        private String transferId;
        private String fileName;
        private TransferType type;
        private JProgressBar progressBar;
        private JLabel statusLabel;
        private JLabel progressLabel;
        private JButton pauseButton;
        private JButton cancelButton;
        private boolean isPaused = false;

        public TransferProgressPanel(String transferId, String fileName, TransferType type) {
            this.transferId = transferId;
            this.fileName = fileName;
            this.type = type;
            
            setLayout(new BorderLayout(10, 5));
            setBorder(BorderFactory.createEmptyBorder(5, 10, 5, 10));
            setMaximumSize(new Dimension(Integer.MAX_VALUE, 60));
            
            initComponents();
        }

        private void initComponents() {
            progressBar = new JProgressBar(0, 100);
            progressBar.setStringPainted(false);
            
            statusLabel = new JLabel(type.getDescription() + ": " + fileName);
            progressLabel = new JLabel("0%");
            
            pauseButton = new JButton("暂停");
            cancelButton = new JButton("取消");
            
            pauseButton.addActionListener(e -> {
                if (isPaused) {
                    clientService.resumeTransfer(transferId);
                    pauseButton.setText("暂停");
                    isPaused = false;
                } else {
                    clientService.pauseTransfer(transferId);
                    pauseButton.setText("继续");
                    isPaused = true;
                }
            });
            
            cancelButton.addActionListener(e -> {
                clientService.cancelTransfer(transferId);
                pauseButton.setEnabled(false);
                cancelButton.setEnabled(false);
            });
            
            JPanel infoPanel = new JPanel(new BorderLayout(5, 0));
            infoPanel.add(statusLabel, BorderLayout.WEST);
            infoPanel.add(progressLabel, BorderLayout.EAST);
            
            JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.RIGHT, 5, 0));
            buttonPanel.add(pauseButton);
            buttonPanel.add(cancelButton);
            
            add(infoPanel, BorderLayout.NORTH);
            add(progressBar, BorderLayout.CENTER);
            add(buttonPanel, BorderLayout.EAST);
        }

        public void updateProgress(int progress, long transferredSize, TransferStatus status, String error) {
            progressBar.setValue(progress);
            progressLabel.setText(progress + "%");
            
            if (status == TransferStatus.TRANSFERRING) {
                progressBar.setForeground(new Color(0, 128, 0));
            } else if (status == TransferStatus.PAUSED) {
                progressBar.setForeground(Color.ORANGE);
                isPaused = true;
                pauseButton.setText("继续");
            } else if (status == TransferStatus.COMPLETED) {
                progressBar.setForeground(new Color(0, 128, 0));
                statusLabel.setText("完成: " + fileName);
                pauseButton.setEnabled(false);
                cancelButton.setEnabled(false);
            } else if (status == TransferStatus.FAILED) {
                progressBar.setForeground(Color.RED);
                statusLabel.setText("失败: " + fileName + (error != null ? " - " + error : ""));
                pauseButton.setEnabled(false);
                cancelButton.setEnabled(false);
            } else if (status == TransferStatus.CANCELLED) {
                progressBar.setForeground(Color.GRAY);
                statusLabel.setText("已取消: " + fileName);
                pauseButton.setEnabled(false);
                cancelButton.setEnabled(false);
            }
        }
    }
}
