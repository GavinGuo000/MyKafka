package com.learnkafka.model;

/**
 * RPC 请求码枚举
 */
public enum RpcCode {
    PRODUCE((byte) 1),
    FETCH((byte) 2),
    METADATA((byte) 3),
    HEARTBEAT((byte) 4),
    COMMIT_OFFSET((byte) 5),
    FETCH_OFFSET((byte) 6);

    private final byte code;

    RpcCode(byte code) {
        this.code = code;
    }

    public byte getCode() {
        return code;
    }

    public static RpcCode fromCode(byte code) {
        for (RpcCode rpc : values()) {
            if (rpc.code == code) return rpc;
        }
        throw new IllegalArgumentException("Unknown RpcCode: " + code);
    }
}
