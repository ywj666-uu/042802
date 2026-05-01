package com.distributed.server.manager;

import com.distributed.common.model.User;
import com.distributed.common.protocol.NettyMessage;
import io.netty.channel.Channel;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.util.concurrent.GlobalEventExecutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.ConcurrentHashMap;

public class ChannelManager {
    private static final Logger logger = LogManager.getLogger(ChannelManager.class);
    
    private static volatile ChannelManager instance;
    
    private final ChannelGroup allChannels;
    private final ConcurrentHashMap<String, Channel> userChannels;
    private final ConcurrentHashMap<String, User> onlineUsers;
    private final ConcurrentHashMap<String, String> channelToUser;

    private ChannelManager() {
        this.allChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
        this.userChannels = new ConcurrentHashMap<>();
        this.onlineUsers = new ConcurrentHashMap<>();
        this.channelToUser = new ConcurrentHashMap<>();
    }

    public static ChannelManager getInstance() {
        if (instance == null) {
            synchronized (ChannelManager.class) {
                if (instance == null) {
                    instance = new ChannelManager();
                }
            }
        }
        return instance;
    }

    public void addChannel(Channel channel) {
        allChannels.add(channel);
        logger.debug("新连接已添加: " + channel.remoteAddress());
    }

    public void removeChannel(Channel channel) {
        String channelId = channel.id().asLongText();
        String userId = channelToUser.remove(channelId);
        
        if (userId != null) {
            userChannels.remove(userId);
            User user = onlineUsers.remove(userId);
            if (user != null) {
                logger.info("用户离线: " + user.getUsername() + " (userId=" + userId + ")");
            }
        }
        
        allChannels.remove(channel);
        logger.debug("连接已移除: " + channel.remoteAddress());
    }

    public void bindUser(Channel channel, User user) {
        String userId = user.getUserId();
        String channelId = channel.id().asLongText();
        
        Channel oldChannel = userChannels.put(userId, channel);
        if (oldChannel != null && !oldChannel.equals(channel)) {
            logger.warn("用户 " + user.getUsername() + " 在其他位置登录，将断开旧连接");
            oldChannel.close();
            String oldChannelId = oldChannel.id().asLongText();
            channelToUser.remove(oldChannelId);
        }
        
        channelToUser.put(channelId, userId);
        onlineUsers.put(userId, user);
        
        logger.info("用户上线: " + user.getUsername() + " (userId=" + userId + ")");
    }

    public void unbindUser(Channel channel) {
        String channelId = channel.id().asLongText();
        String userId = channelToUser.remove(channelId);
        
        if (userId != null) {
            Channel boundChannel = userChannels.get(userId);
            if (boundChannel != null && boundChannel.equals(channel)) {
                userChannels.remove(userId);
                User user = onlineUsers.remove(userId);
                if (user != null) {
                    logger.info("用户离线: " + user.getUsername() + " (userId=" + userId + ")");
                }
            }
        }
    }

    public Channel getChannel(String userId) {
        return userChannels.get(userId);
    }

    public User getUser(Channel channel) {
        String channelId = channel.id().asLongText();
        String userId = channelToUser.get(channelId);
        if (userId != null) {
            return onlineUsers.get(userId);
        }
        return null;
    }

    public boolean isUserOnline(String userId) {
        return userChannels.containsKey(userId);
    }

    public int getOnlineUserCount() {
        return onlineUsers.size();
    }

    public ConcurrentHashMap<String, User> getOnlineUsers() {
        return onlineUsers;
    }

    public void broadcast(NettyMessage message) {
        allChannels.writeAndFlush(message);
        logger.debug("广播消息: " + message.getType());
    }

    public boolean sendToUser(String userId, NettyMessage message) {
        Channel channel = userChannels.get(userId);
        if (channel != null && channel.isActive()) {
            channel.writeAndFlush(message);
            logger.debug("发送消息给用户 " + userId + ": " + message.getType());
            return true;
        }
        logger.warn("用户 " + userId + " 不在线，无法发送消息");
        return false;
    }

    public void sendToAllExcept(String excludeUserId, NettyMessage message) {
        for (ConcurrentHashMap.Entry<String, Channel> entry : userChannels.entrySet()) {
            if (!entry.getKey().equals(excludeUserId)) {
                Channel channel = entry.getValue();
                if (channel.isActive()) {
                    channel.writeAndFlush(message);
                }
            }
        }
    }

    public void shutdown() {
        allChannels.close().awaitUninterruptibly();
        userChannels.clear();
        onlineUsers.clear();
        channelToUser.clear();
        logger.info("ChannelManager已关闭，所有连接已断开");
    }
}
