package com.learnkafka.net.server;

import com.learnkafka.model.RpcCode;

/**
 * 请求分发处理器接口
 */
public interface RequestHandler {

    /**
     * 处理 RPC 请求
     * @param rpcCode 请求类型
     * @param payload 请求数据
     * @return 响应数据
     */
    byte[] handle(RpcCode rpcCode, byte[] payload) throws Exception;
}
