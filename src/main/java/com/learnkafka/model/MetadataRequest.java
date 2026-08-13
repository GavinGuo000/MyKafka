package com.learnkafka.model;

import java.io.*;

/**
 * 元数据请求
 */
public class MetadataRequest implements Serializable {
    private static final long serialVersionUID = 1L;

    private String topic; // null 表示查询全部

    public MetadataRequest() {}

    public MetadataRequest(String topic) {
        this.topic = topic;
    }

    public String getTopic() { return topic; }

    public byte[] toBytes() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeBoolean(topic != null);
        if (topic != null) dos.writeUTF(topic);
        dos.flush();
        return bos.toByteArray();
    }

    public static MetadataRequest fromBytes(byte[] data) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
        MetadataRequest req = new MetadataRequest();
        boolean hasTopic = dis.readBoolean();
        if (hasTopic) req.topic = dis.readUTF();
        return req;
    }
}
