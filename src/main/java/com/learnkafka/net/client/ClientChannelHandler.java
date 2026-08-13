package com.learnkafka.net.client;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 客户端 Channel Handler：接收服务端响应
 */
public class ClientChannelHandler extends ChannelInboundHandlerAdapter {
    private static final Logger log = LoggerFactory.getLogger(ClientChannelHandler.class);

    // 等待响应的 future 队列（简化实现：同一连接串行请求）
    private volatile CompletableFuture<byte[]> pendingFuture;

    public void setPendingFuture(CompletableFuture<byte[]> future) {
        this.pendingFuture = future;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf buf = (ByteBuf) msg;
        try {
            int payloadLen = buf.readInt();
            byte[] payload = new byte[payloadLen];
            buf.readBytes(payload);

            if (pendingFuture != null) {
                pendingFuture.complete(payload);
                pendingFuture = null;
            }
        } finally {
            buf.release();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Client channel exception", cause);
        if (pendingFuture != null) {
            pendingFuture.completeExceptionally(cause);
            pendingFuture = null;
        }
        ctx.close();
    }
}
