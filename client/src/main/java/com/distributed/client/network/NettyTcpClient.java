package com.distributed.client.network;

import com.distributed.client.config.NettyClientConfig;
import com.distributed.common.codec.NettyMessageDecoder;
import com.distributed.common.codec.NettyMessageEncoder;
import com.distributed.common.protocol.MessageType;
import com.distributed.common.protocol.NettyMessage;
import com.distributed.common.util.IdGenerator;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class NettyTcpClient {
    private static final Logger logger = LogManager.getLogger(NettyTcpClient.class);
    
    private final NettyClientConfig config;
    private EventLoopGroup group;
    private Channel channel;
    private final NettyClientHandler handler;
    
    private boolean connected = false;
    private final AtomicInteger sequenceGenerator = new AtomicInteger(0);
    private final ConcurrentMap<Integer, CompletableFuture<NettyMessage>> pendingRequests = new ConcurrentHashMap<>();
    
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    private ScheduledFuture<?> pingFuture;

    public NettyTcpClient(NettyClientConfig config) {
        this.config = config;
        this.handler = new NettyClientHandler(this);
    }

    public boolean connect() throws InterruptedException {
        if (connected) {
            return true;
        }
        
        group = new NioEventLoopGroup(config.getWorkerThreads());
        
        try {
            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, config.getConnectionTimeout())
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();
                        
                        pipeline.addLast("idleStateHandler", 
                            new IdleStateHandler(0, 0, 30, TimeUnit.SECONDS));
                        
                        pipeline.addLast("messageDecoder", new NettyMessageDecoder());
                        pipeline.addLast("messageEncoder", new NettyMessageEncoder());
                        
                        pipeline.addLast("clientHandler", handler);
                    }
                });
            
            ChannelFuture future = bootstrap.connect(config.getServerHost(), config.getServerTcpPort()).sync();
            channel = future.channel();
            connected = true;
            
            startPingTask();
            
            logger.info("Netty TCP客户端已连接到服务器: " + config.getServerHost() + ":" + config.getServerTcpPort());
            return true;
            
        } catch (InterruptedException e) {
            logger.error("连接服务器失败", e);
            disconnect();
            throw e;
        }
    }

    public void disconnect() {
        connected = false;
        
        if (pingFuture != null) {
            pingFuture.cancel(true);
        }
        scheduler.shutdown();
        
        if (channel != null && channel.isActive()) {
            channel.close();
        }
        
        if (group != null) {
            group.shutdownGracefully();
        }
        
        pendingRequests.forEach((seq, future) -> {
            future.completeExceptionally(new CancellationException("连接已关闭"));
        });
        pendingRequests.clear();
        
        logger.info("Netty TCP客户端已断开连接");
    }

    private void startPingTask() {
        pingFuture = scheduler.scheduleAtFixedRate(() -> {
            if (connected && channel != null && channel.isActive()) {
                try {
                    sendMessageAsync(MessageType.PING, null, null)
                        .whenComplete((response, ex) -> {
                            if (ex != null) {
                                logger.warn("Ping失败", ex);
                            }
                        });
                } catch (Exception e) {
                    logger.warn("发送Ping失败", e);
                }
            }
        }, 10, 10, TimeUnit.SECONDS);
    }

    public CompletableFuture<NettyMessage> sendMessageAsync(MessageType type, 
            Map<String, Object> headers, Object body) {
        if (!connected) {
            CompletableFuture<NettyMessage> future = new CompletableFuture<>();
            future.completeExceptionally(new IllegalStateException("未连接到服务器"));
            return future;
        }
        
        NettyMessage message = new NettyMessage(type);
        int sequence = sequenceGenerator.incrementAndGet();
        message.setSequence(sequence);
        
        if (headers != null) {
            message.setHeaders(headers);
        }
        message.setBody(body);
        
        CompletableFuture<NettyMessage> future = new CompletableFuture<>();
        pendingRequests.put(sequence, future);
        
        channel.writeAndFlush(message).addListener((ChannelFutureListener) f -> {
            if (!f.isSuccess()) {
                pendingRequests.remove(sequence);
                future.completeExceptionally(f.cause());
            }
        });
        
        scheduler.schedule(() -> {
            CompletableFuture<NettyMessage> pending = pendingRequests.remove(sequence);
            if (pending != null && !pending.isDone()) {
                pending.completeExceptionally(new TimeoutException("请求超时"));
            }
        }, config.getConnectionTimeout(), TimeUnit.MILLISECONDS);
        
        return future;
    }

    public NettyMessage sendMessage(MessageType type, Map<String, Object> headers, Object body) 
            throws Exception {
        CompletableFuture<NettyMessage> future = sendMessageAsync(type, headers, body);
        try {
            return future.get(config.getConnectionTimeout(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new Exception("请求超时", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new Exception(cause);
        }
    }

    void handleResponse(NettyMessage response) {
        int sequence = response.getSequence();
        CompletableFuture<NettyMessage> future = pendingRequests.remove(sequence);
        if (future != null) {
            future.complete(response);
        }
    }

    public boolean isConnected() {
        return connected && channel != null && channel.isActive();
    }

    public NettyClientConfig getConfig() {
        return config;
    }
}
