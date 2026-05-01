package com.distributed.client.network;

import com.distributed.common.protocol.NettyMessage;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class NettyClientHandler extends SimpleChannelInboundHandler<NettyMessage> {
    private static final Logger logger = LogManager.getLogger(NettyClientHandler.class);
    
    private final NettyTcpClient client;

    public NettyClientHandler(NettyTcpClient client) {
        this.client = client;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        logger.info("连接到服务器: " + ctx.channel().remoteAddress());
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        logger.info("与服务器断开连接: " + ctx.channel().remoteAddress());
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, NettyMessage message) {
        logger.debug("收到服务器消息: " + message.getType());
        client.handleResponse(message);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("客户端通道异常", cause);
        ctx.close();
    }
}
