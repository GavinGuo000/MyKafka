package com.learnkafka.net.client;

import com.learnkafka.model.RpcCode;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;

/**
 * Netty RPC 客户端：Broker 之间通信、Producer/Consumer 连接 Broker
 */
public class KafkaNettyClient {
    private static final Logger log = LoggerFactory.getLogger(KafkaNettyClient.class);

    private EventLoopGroup group;
    private final ConcurrentHashMap<String, Channel> connections = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ClientChannelHandler> handlers = new ConcurrentHashMap<>();

    public void init() {
        group = new NioEventLoopGroup(2);
    }

    /**
     * 获取或创建到指定 Broker 的连接
     */
    private Channel getOrCreateConnection(String host, int port) throws InterruptedException {
        String key = host + ":" + port;
        Channel channel = connections.get(key);
        if (channel != null && channel.isActive()) {
            return channel;
        }

        ClientChannelHandler handler = new ClientChannelHandler();
        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(group)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();
                        pipeline.addLast(new LengthFieldBasedFrameDecoder(10 * 1024 * 1024, 0, 4, 0, 4));
                        pipeline.addLast(handler);
                    }
                })
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000);

        ChannelFuture future = bootstrap.connect(host, port).sync();
        channel = future.channel();
        connections.put(key, channel);
        handlers.put(key, handler);
        return channel;
    }

    /**
     * 同步发送 RPC 请求并等待响应
     */
    public byte[] sendSync(String host, int port, RpcCode rpcCode, byte[] payload, long timeoutMs) throws Exception {
        Channel channel = getOrCreateConnection(host, port);
        String key = host + ":" + port;
        ClientChannelHandler handler = handlers.get(key);

        CompletableFuture<byte[]> future = new CompletableFuture<>();
        handler.setPendingFuture(future);

        // 发送请求：[rpcCode:1][payloadLen:4][payload]
        ByteBuf buf = channel.alloc().buffer(1 + 4 + payload.length);
        buf.writeByte(rpcCode.getCode());
        buf.writeInt(payload.length);
        buf.writeBytes(payload);
        channel.writeAndFlush(buf);

        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new IOException("RPC timeout to " + host + ":" + port, e);
        }
    }

    /**
     * 关闭连接
     */
    public void closeConnection(String host, int port) {
        String key = host + ":" + port;
        Channel ch = connections.remove(key);
        if (ch != null) ch.close();
        handlers.remove(key);
    }

    /**
     * 关闭所有连接
     */
    public void shutdown() {
        for (Channel ch : connections.values()) {
            ch.close();
        }
        connections.clear();
        handlers.clear();
        if (group != null) group.shutdownGracefully();
    }
}
