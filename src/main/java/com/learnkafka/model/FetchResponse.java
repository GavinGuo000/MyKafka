package com.learnkafka.model;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

/**
 * 拉取响应
 */
public class FetchResponse implements Serializable {
    private static final long serialVersionUID = 1L;

    private boolean success;
    private long highWatermark; // 当前分区 HW
    private List<MessageRecord> records;
    private String error;

    public FetchResponse() {}

    public FetchResponse(boolean success, long highWatermark, List<MessageRecord> records, String error) {
        this.success = success;
        this.highWatermark = highWatermark;
        this.records = records;
        this.error = error;
    }

    public static FetchResponse ok(long hw, List<MessageRecord> records) {
        return new FetchResponse(true, hw, records, null);
    }

    public static FetchResponse fail(String error) {
        return new FetchResponse(false, -1, new ArrayList<>(), error);
    }

    public boolean isSuccess() { return success; }
    public long getHighWatermark() { return highWatermark; }
    public List<MessageRecord> getRecords() { return records; }
    public String getError() { return error; }

    public byte[] toBytes() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeBoolean(success);
        dos.writeLong(highWatermark);
        dos.writeBoolean(error != null);
        if (error != null) dos.writeUTF(error);
        int count = records != null ? records.size() : 0;
        dos.writeInt(count);
        for (int i = 0; i < count; i++) {
            byte[] rb = records.get(i).toBytes();
            dos.writeInt(rb.length);
            dos.write(rb);
        }
        dos.flush();
        return bos.toByteArray();
    }

    public static FetchResponse fromBytes(byte[] data) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
        FetchResponse resp = new FetchResponse();
        resp.success = dis.readBoolean();
        resp.highWatermark = dis.readLong();
        boolean hasError = dis.readBoolean();
        if (hasError) resp.error = dis.readUTF();
        int count = dis.readInt();
        resp.records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int len = dis.readInt();
            byte[] rb = new byte[len];
            dis.readFully(rb);
            resp.records.add(MessageRecord.fromBytes(rb, 0));
        }
        return resp;
    }
}
