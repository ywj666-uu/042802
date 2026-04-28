package com.distributed.server.network;

import com.distributed.common.codec.NettyMessageDecoder;
import com.distributed.common.codec.NettyMessageEncoder;
import com.distributed.server.config.NettyServerConfig;
import com.distributed.server.manager.ChannelManager;
import com.distributed.server.service.*;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.TimeUnit;

public class NettyTcpServer {
    private static final Logger logger = LogManager.getLogger(NettyTcpServer.class);
    
    private final NettyServerConfig config;
    private final AuthService authService;
    private final FileService fileService;
    private final QuotaService quotaService;
    private final LogService logService;
    private final UdpTransferService udpTransferService;
    private final ChannelManager channelManager;
    
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    private boolean running = false;

    public NettyTcpServer(NettyServerConfig config, AuthService authService, 
                          FileService fileService, QuotaService quotaService,
                          LogService logService, UdpTransferService udpTransferService) {
        this.config = config;
        this.authService = authService;
        this.fileService = fileService;
        this.quotaService = quotaService;
        this.logService = logService;
        this.udpTransferService = udpTransferService;
        this.channelManager = ChannelManager.getInstance();
    }

    public void start() throws InterruptedException {
        if (running) {
            return;
        }
        
        bossGroup = new NioEventLoopGroup(config.getBossThreads());
        workerGroup = new NioEventLoopGroup(config.getWorkerThreads());
        
        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();
                        
                        pipeline.addLast("idleStateHandler", 
                            new IdleStateHandler(0, 0, 60, TimeUnit.SECONDS));
                        
                        pipeline.addLast("messageDecoder", new NettyMessageDecoder());
                        pipeline.addLast("messageEncoder", new NettyMessageEncoder());
                        
                        pipeline.addLast("connectionHandler", new ChannelInboundHandlerAdapter() {
                            @Override
                            public void channelActive(ChannelHandlerContext ctx) throws Exception {
                                try {
                                    channelManager.addChannel(ctx.channel());
                                } catch (Exception e) {
                                    logger.warn("添加通道失败: " + e.getMessage());
                                }
                                super.channelActive(ctx);
                            }
                            
                            @Override
                            public void channelInactive(ChannelHandlerContext ctx) throws Exception {
                                try {
                                    channelManager.removeChannel(ctx.channel());
                                } catch (Exception e) {
                                    logger.warn("移除通道失败: " + e.getMessage());
                                }
                                super.channelInactive(ctx);
                            }
                        });
                        
                        pipeline.addLast("serverHandler", new NettyServerHandler(
                            authService, fileService, quotaService, logService, 
                            udpTransferService, config, channelManager
                        ));
                    }
                });
            
            ChannelFuture future = bootstrap.bind(config.getTcpPort()).sync();
            serverChannel = future.channel();
            running = true;
            
            logger.info("Netty TCP服务器已启动，监听端口: " + config.getTcpPort());
            logger.info("Boss线程数: " + config.getBossThreads());
            logger.info("Worker线程数: " + config.getWorkerThreads());
            
        } catch (InterruptedException e) {
            logger.error("启动TCP服务器失败", e);
            stop();
            throw e;
        }
    }

    public void stop() {
        running = false;
        
        if (channelManager != null) {
            channelManager.shutdown();
        }
        
        if (serverChannel != null) {
            serverChannel.close();
        }
        
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        
        logger.info("Netty TCP服务器已停止");
    }

    public boolean isRunning() {
        return running;
    }

    public void waitForShutdown() throws InterruptedException {
        if (serverChannel != null) {
            serverChannel.closeFuture().sync();
        }
    }
}
