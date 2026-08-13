package com.learnkafka.model;

import java.io.*;

/**
 * 拉取请求（消费 / 副本同步复用）
 */
public class FetchRequest implements Serializable {
    private static final long serialVersionUID = 1L;

    private String topic;
    private int partition;
    private long fetchOffset;   // 从哪个 offset 开始拉取
    private int maxBytes;       // 最大拉取字节数
    private int followerBrokerId; // 如果是 follower 同步，携带 follower 的 brokerId；-1 表示消费者

    public FetchRequest() {}

    public FetchRequest(String topic, int partition, long fetchOffset, int maxBytes, int followerBrokerId) {
        this.topic = topic;
        this.partition = partition;
        this.fetchOffset = fetchOffset;
        this.maxBytes = maxBytes;
        this.followerBrokerId = followerBrokerId;
    }

    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public long getFetchOffset() { return fetchOffset; }
    public int getMaxBytes() { return maxBytes; }
    public int getFollowerBrokerId() { return followerBrokerId; }
    public boolean isFollowerFetch() { return followerBrokerId >= 0; }

    public byte[] toBytes() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeUTF(topic);
        dos.writeInt(partition);
        dos.writeLong(fetchOffset);
        dos.writeInt(maxBytes);
        dos.writeInt(followerBrokerId);
        dos.flush();
        return bos.toByteArray();
    }

    public static FetchRequest fromBytes(byte[] data) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
        FetchRequest req = new FetchRequest();
        req.topic = dis.readUTF();
        req.partition = dis.readInt();
        req.fetchOffset = dis.readLong();
        req.maxBytes = dis.readInt();
        req.followerBrokerId = dis.readInt();
        return req;
    }
}
