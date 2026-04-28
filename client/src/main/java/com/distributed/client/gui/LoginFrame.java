package com.distributed.client.gui;

import com.distributed.client.config.NettyClientConfig;
import com.distributed.client.service.ClientService;
import com.distributed.common.model.User;

import javax.swing.*;
import java.awt.*;
import java.awt.event.ActionEvent;
import java.awt.event.ActionListener;

public class LoginFrame extends JFrame {
    private JTextField hostField;
    private JTextField portField;
    private JTextField usernameField;
    private JPasswordField passwordField;
    private JButton loginButton;
    private JButton registerButton;
    private JButton connectButton;
    private JLabel statusLabel;
    
    private ClientService clientService;
    private NettyClientConfig config;
    private boolean connected = false;

    public LoginFrame() {
        config = new NettyClientConfig();
        
        setTitle("分布式文件共享系统 - 登录");
        setSize(450, 400);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLocationRelativeTo(null);
        setResizable(false);
        
        initComponents();
        setupLayout();
        setupListeners();
    }

    private void initComponents() {
        hostField = new JTextField(config.getServerHost(), 20);
        portField = new JTextField(String.valueOf(config.getServerTcpPort()), 10);
        usernameField = new JTextField(20);
        passwordField = new JPasswordField(20);
        
        loginButton = new JButton("登录");
        registerButton = new JButton("注册");
        connectButton = new JButton("连接");
        
        statusLabel = new JLabel("未连接");
        statusLabel.setForeground(Color.RED);
        
        loginButton.setEnabled(false);
        registerButton.setEnabled(false);
    }

    private void setupLayout() {
        setLayout(new BorderLayout(10, 10));
        
        JPanel titlePanel = new JPanel();
        titlePanel.setLayout(new FlowLayout(FlowLayout.CENTER, 10, 20));
        JLabel titleLabel = new JLabel("分布式文件共享系统");
        titleLabel.setFont(new Font("微软雅黑", Font.BOLD, 20));
        titlePanel.add(titleLabel);
        
        JPanel mainPanel = new JPanel();
        mainPanel.setLayout(new GridBagLayout());
        mainPanel.setBorder(BorderFactory.createEmptyBorder(20, 20, 20, 20));
        
        GridBagConstraints gbc = new GridBagConstraints();
        gbc.insets = new Insets(5, 5, 5, 5);
        gbc.anchor = GridBagConstraints.WEST;
        
        int row = 0;
        
        gbc.gridx = 0;
        gbc.gridy = row;
        mainPanel.add(new JLabel("服务器地址:"), gbc);
        
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        mainPanel.add(hostField, gbc);
        
        gbc.gridx = 2;
        gbc.fill = GridBagConstraints.NONE;
        gbc.weightx = 0;
        mainPanel.add(new JLabel("端口:"), gbc);
        
        gbc.gridx = 3;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        mainPanel.add(portField, gbc);
        
        gbc.gridx = 4;
        gbc.fill = GridBagConstraints.NONE;
        mainPanel.add(connectButton, gbc);
        
        row++;
        gbc.gridx = 0;
        gbc.gridy = row;
        gbc.gridwidth = 5;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.insets = new Insets(15, 5, 5, 5);
        JSeparator separator = new JSeparator();
        mainPanel.add(separator, gbc);
        
        row++;
        gbc.gridwidth = 1;
        gbc.fill = GridBagConstraints.NONE;
        gbc.insets = new Insets(20, 5, 5, 5);
        gbc.gridx = 0;
        gbc.gridy = row;
        mainPanel.add(new JLabel("用户名:"), gbc);
        
        gbc.gridx = 1;
        gbc.gridwidth = 4;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        mainPanel.add(usernameField, gbc);
        
        row++;
        gbc.gridwidth = 1;
        gbc.fill = GridBagConstraints.NONE;
        gbc.insets = new Insets(5, 5, 5, 5);
        gbc.gridx = 0;
        gbc.gridy = row;
        mainPanel.add(new JLabel("密码:"), gbc);
        
        gbc.gridx = 1;
        gbc.gridwidth = 4;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        mainPanel.add(passwordField, gbc);
        
        row++;
        gbc.gridy = row;
        gbc.gridx = 1;
        gbc.gridwidth = 1;
        gbc.fill = GridBagConstraints.NONE;
        gbc.insets = new Insets(20, 5, 5, 5);
        mainPanel.add(loginButton, gbc);
        
        gbc.gridx = 2;
        mainPanel.add(registerButton, gbc);
        
        JPanel statusPanel = new JPanel(new FlowLayout(FlowLayout.LEFT));
        statusPanel.setBorder(BorderFactory.createEmptyBorder(5, 10, 5, 10));
        statusPanel.add(new JLabel("状态: "));
        statusPanel.add(statusLabel);
        
        add(titlePanel, BorderLayout.NORTH);
        add(mainPanel, BorderLayout.CENTER);
        add(statusPanel, BorderLayout.SOUTH);
    }

    private void setupListeners() {
        connectButton.addActionListener(new ActionListener() {
            @Override
            public void actionPerformed(ActionEvent e) {
                connectToServer();
            }
        });
        
        loginButton.addActionListener(new ActionListener() {
            @Override
            public void actionPerformed(ActionEvent e) {
                login();
            }
        });
        
        registerButton.addActionListener(new ActionListener() {
            @Override
            public void actionPerformed(ActionEvent e) {
                showRegisterDialog();
            }
        });
        
        passwordField.addActionListener(new ActionListener() {
            @Override
            public void actionPerformed(ActionEvent e) {
                if (loginButton.isEnabled()) {
                    login();
                }
            }
        });
    }

    private void connectToServer() {
        String host = hostField.getText().trim();
        String portStr = portField.getText().trim();
        
        if (host.isEmpty()) {
            JOptionPane.showMessageDialog(this, "请输入服务器地址", "错误", JOptionPane.ERROR_MESSAGE);
            return;
        }
        
        int port;
        try {
            port = Integer.parseInt(portStr);
        } catch (NumberFormatException e) {
            JOptionPane.showMessageDialog(this, "端口号无效", "错误", JOptionPane.ERROR_MESSAGE);
            return;
        }
        
        connectButton.setEnabled(false);
        statusLabel.setText("正在连接...");
        statusLabel.setForeground(Color.ORANGE);
        
        new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    config.setServerHost(host);
                    config.setServerTcpPort(port);
                    clientService = new ClientService(config);
                    
                    if (clientService.connect()) {
                        SwingUtilities.invokeLater(new Runnable() {
                            @Override
                            public void run() {
                                connected = true;
                                connectButton.setEnabled(false);
                                hostField.setEnabled(false);
                                portField.setEnabled(false);
                                loginButton.setEnabled(true);
                                registerButton.setEnabled(true);
                                statusLabel.setText("已连接");
                                statusLabel.setForeground(new Color(0, 128, 0));
                            }
                        });
                    }
                } catch (final Exception e) {
                    SwingUtilities.invokeLater(new Runnable() {
                        @Override
                        public void run() {
                            connectButton.setEnabled(true);
                            statusLabel.setText("连接失败: " + e.getMessage());
                            statusLabel.setForeground(Color.RED);
                            JOptionPane.showMessageDialog(LoginFrame.this, 
                                "连接服务器失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
                        }
                    });
                }
            }
        }).start();
    }

    private void login() {
        if (!connected) {
            return;
        }
        
        String username = usernameField.getText().trim();
        String password = new String(passwordField.getPassword());
        
        if (username.isEmpty() || password.isEmpty()) {
            JOptionPane.showMessageDialog(this, "请输入用户名和密码", "提示", JOptionPane.WARNING_MESSAGE);
            return;
        }
        
        loginButton.setEnabled(false);
        
        new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    final User user = clientService.login(username, password);
                    
                    SwingUtilities.invokeLater(new Runnable() {
                        @Override
                        public void run() {
                            openMainFrame(user);
                        }
                    });
                    
                } catch (final Exception e) {
                    SwingUtilities.invokeLater(new Runnable() {
                        @Override
                        public void run() {
                            loginButton.setEnabled(true);
                            JOptionPane.showMessageDialog(LoginFrame.this, 
                                "登录失败: " + e.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
                        }
                    });
                }
            }
        }).start();
    }

    private void showRegisterDialog() {
        if (!connected) {
            return;
        }
        
        JDialog registerDialog = new JDialog(this, "用户注册", true);
        registerDialog.setSize(350, 250);
        registerDialog.setLocationRelativeTo(this);
        registerDialog.setResizable(false);
        
        JPanel panel = new JPanel(new GridBagLayout());
        panel.setBorder(BorderFactory.createEmptyBorder(20, 20, 20, 20));
        
        GridBagConstraints gbc = new GridBagConstraints();
        gbc.insets = new Insets(5, 5, 5, 5);
        gbc.anchor = GridBagConstraints.WEST;
        
        JTextField regUsernameField = new JTextField(20);
        JPasswordField regPasswordField = new JPasswordField(20);
        JPasswordField regConfirmPasswordField = new JPasswordField(20);
        JButton regButton = new JButton("注册");
        JButton cancelButton = new JButton("取消");
        
        int row = 0;
        
        gbc.gridx = 0;
        gbc.gridy = row;
        panel.add(new JLabel("用户名:"), gbc);
        
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        panel.add(regUsernameField, gbc);
        
        row++;
        gbc.fill = GridBagConstraints.NONE;
        gbc.weightx = 0;
        gbc.gridx = 0;
        gbc.gridy = row;
        panel.add(new JLabel("密码:"), gbc);
        
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        panel.add(regPasswordField, gbc);
        
        row++;
        gbc.fill = GridBagConstraints.NONE;
        gbc.weightx = 0;
        gbc.gridx = 0;
        gbc.gridy = row;
        panel.add(new JLabel("确认密码:"), gbc);
        
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.HORIZONTAL;
        gbc.weightx = 1.0;
        panel.add(regConfirmPasswordField, gbc);
        
        row++;
        gbc.gridy = row;
        gbc.gridx = 1;
        gbc.fill = GridBagConstraints.NONE;
        gbc.weightx = 0;
        gbc.insets = new Insets(15, 5, 5, 5);
        
        JPanel buttonPanel = new JPanel(new FlowLayout(FlowLayout.CENTER, 10, 0));
        buttonPanel.add(regButton);
        buttonPanel.add(cancelButton);
        panel.add(buttonPanel, gbc);
        
        registerDialog.add(panel);
        
        regButton.addActionListener(new ActionListener() {
            @Override
            public void actionPerformed(ActionEvent e) {
                String username = regUsernameField.getText().trim();
                String password = new String(regPasswordField.getPassword());
                String confirmPassword = new String(regConfirmPasswordField.getPassword());
                
                if (username.isEmpty() || password.isEmpty()) {
                    JOptionPane.showMessageDialog(registerDialog, "请填写所有字段", "提示", JOptionPane.WARNING_MESSAGE);
                    return;
                }
                
                if (!password.equals(confirmPassword)) {
                    JOptionPane.showMessageDialog(registerDialog, "两次密码输入不一致", "错误", JOptionPane.ERROR_MESSAGE);
                    return;
                }
                
                if (clientService.getCurrentUser() != null && clientService.getCurrentUser().isAdmin()) {
                    int choice = JOptionPane.showConfirmDialog(registerDialog, 
                        "是否创建为管理员账户?", "角色选择", 
                        JOptionPane.YES_NO_OPTION, JOptionPane.QUESTION_MESSAGE);
                    
                    try {
                        if (choice == JOptionPane.YES_OPTION) {
                            clientService.createUser(username, password, com.distributed.common.model.UserRole.ADMIN);
                        } else {
                            clientService.createUser(username, password, com.distributed.common.model.UserRole.NORMAL);
                        }
                        JOptionPane.showMessageDialog(registerDialog, "注册成功!", "成功", JOptionPane.INFORMATION_MESSAGE);
                        registerDialog.dispose();
                    } catch (Exception ex) {
                        JOptionPane.showMessageDialog(registerDialog, "注册失败: " + ex.getMessage(), "错误", JOptionPane.ERROR_MESSAGE);
                    }
                } else {
                    JOptionPane.showMessageDialog(registerDialog, "普通用户无法注册，请联系管理员", "提示", JOptionPane.INFORMATION_MESSAGE);
                }
            }
        });
        
        cancelButton.addActionListener(new ActionListener() {
            @Override
            public void actionPerformed(ActionEvent e) {
                registerDialog.dispose();
            }
        });
        
        registerDialog.setVisible(true);
    }

    private void openMainFrame(User user) {
        MainFrame mainFrame = new MainFrame(clientService, user);
        mainFrame.setVisible(true);
        this.dispose();
    }

    public static void main(String[] args) {
        try {
            UIManager.setLookAndFeel(UIManager.getSystemLookAndFeelClassName());
        } catch (Exception e) {
        }
        
        SwingUtilities.invokeLater(new Runnable() {
            @Override
            public void run() {
                new LoginFrame().setVisible(true);
            }
        });
    }
}
