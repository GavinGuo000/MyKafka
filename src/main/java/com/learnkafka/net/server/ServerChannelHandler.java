package com.learnkafka.net.server;

import com.learnkafka.model.RpcCode;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 服务端 Channel Handler：解码 RPC 请求，分发给 RequestHandler
 */
public class ServerChannelHandler extends ChannelInboundHandlerAdapter {
    private static final Logger log = LoggerFactory.getLogger(ServerChannelHandler.class);

    private final RequestHandler requestHandler;

    public ServerChannelHandler(RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf buf = (ByteBuf) msg;
        try {
            // 协议格式：[rpcCode:1][payloadLen:4][payload]
            byte rpcCodeByte = buf.readByte();
            RpcCode rpcCode = RpcCode.fromCode(rpcCodeByte);
            int payloadLen = buf.readInt();
            byte[] payload = new byte[payloadLen];
            buf.readBytes(payload);

            byte[] responsePayload = requestHandler.handle(rpcCode, payload);

            // 响应格式：[payloadLen:4][payload]
            ByteBuf respBuf = ctx.alloc().buffer(4 + responsePayload.length);
            respBuf.writeInt(responsePayload.length);
            respBuf.writeBytes(responsePayload);
            ctx.writeAndFlush(respBuf);

        } catch (Exception e) {
            log.error("Error processing request", e);
            // 发送错误响应
            byte[] errorPayload = new byte[]{0}; // 简单错误标记
            ByteBuf respBuf = ctx.alloc().buffer(5);
            respBuf.writeInt(1);
            respBuf.writeByte(0);
            ctx.writeAndFlush(respBuf);
        } finally {
            buf.release();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Channel exception", cause);
        ctx.close();
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        log.debug("Client connected: {}", ctx.channel().remoteAddress());
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        log.debug("Client disconnected: {}", ctx.channel().remoteAddress());
    }
}
