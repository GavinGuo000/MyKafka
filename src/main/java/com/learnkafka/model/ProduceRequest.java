package com.learnkafka.model;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

/**
 * 生产请求
 */
public class ProduceRequest implements Serializable {
    private static final long serialVersionUID = 1L;

    private String topic;
    private int partition;
    private List<MessageRecord> records;
    private int acks; // -1 表示等待全部 ISR 确认

    public ProduceRequest() {}

    public ProduceRequest(String topic, int partition, List<MessageRecord> records, int acks) {
        this.topic = topic;
        this.partition = partition;
        this.records = records;
        this.acks = acks;
    }

    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public List<MessageRecord> getRecords() { return records; }
    public int getAcks() { return acks; }

    public byte[] toBytes() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeUTF(topic);
        dos.writeInt(partition);
        dos.writeInt(acks);
        dos.writeInt(records.size());
        for (MessageRecord rec : records) {
            byte[] rb = rec.toBytes();
            dos.writeInt(rb.length);
            dos.write(rb);
        }
        dos.flush();
        return bos.toByteArray();
    }

    public static ProduceRequest fromBytes(byte[] data) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
        ProduceRequest req = new ProduceRequest();
        req.topic = dis.readUTF();
        req.partition = dis.readInt();
        req.acks = dis.readInt();
        int count = dis.readInt();
        req.records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int len = dis.readInt();
            byte[] rb = new byte[len];
            dis.readFully(rb);
            req.records.add(MessageRecord.fromBytes(rb, 0));
        }
        return req;
    }
}
