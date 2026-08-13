package com.learnkafka.model;

import java.io.*;

/**
 * 生产响应
 */
public class ProduceResponse implements Serializable {
    private static final long serialVersionUID = 1L;

    private boolean success;
    private long baseOffset; // 写入的起始 offset
    private String error;

    public ProduceResponse() {}

    public ProduceResponse(boolean success, long baseOffset, String error) {
        this.success = success;
        this.baseOffset = baseOffset;
        this.error = error;
    }

    public static ProduceResponse ok(long baseOffset) {
        return new ProduceResponse(true, baseOffset, null);
    }

    public static ProduceResponse fail(String error) {
        return new ProduceResponse(false, -1, error);
    }

    public boolean isSuccess() { return success; }
    public long getBaseOffset() { return baseOffset; }
    public String getError() { return error; }

    public byte[] toBytes() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeBoolean(success);
        dos.writeLong(baseOffset);
        dos.writeBoolean(error != null);
        if (error != null) dos.writeUTF(error);
        dos.flush();
        return bos.toByteArray();
    }

    public static ProduceResponse fromBytes(byte[] data) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
        ProduceResponse resp = new ProduceResponse();
        resp.success = dis.readBoolean();
        resp.baseOffset = dis.readLong();
        boolean hasError = dis.readBoolean();
        if (hasError) resp.error = dis.readUTF();
        return resp;
    }
}
