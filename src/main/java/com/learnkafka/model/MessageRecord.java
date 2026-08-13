package com.learnkafka.model;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;

/**
 * 消息记录：单条 Kafka 消息
 */
public class MessageRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    private long logOffset;     // 在 partition 中的逻辑偏移
    private long timestamp;     // 时间戳
    private byte[] key;         // 消息 key
    private byte[] value;       // 消息 value

    public MessageRecord() {}

    public MessageRecord(long logOffset, long timestamp, byte[] key, byte[] value) {
        this.logOffset = logOffset;
        this.timestamp = timestamp;
        this.key = key;
        this.value = value;
    }

    public static MessageRecord of(long offset, String key, String value) {
        return new MessageRecord(offset, System.currentTimeMillis(),
                key != null ? key.getBytes(StandardCharsets.UTF_8) : null,
                value != null ? value.getBytes(StandardCharsets.UTF_8) : null);
    }

    public long getLogOffset() { return logOffset; }
    public void setLogOffset(long logOffset) { this.logOffset = logOffset; }
    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
    public byte[] getKey() { return key; }
    public void setKey(byte[] key) { this.key = key; }
    public byte[] getValue() { return value; }
    public void setValue(byte[] value) { this.value = value; }

    public String getKeyAsString() {
        return key != null ? new String(key, StandardCharsets.UTF_8) : null;
    }

    public String getValueAsString() {
        return value != null ? new String(value, StandardCharsets.UTF_8) : null;
    }

    /**
     * 序列化为字节数组：[offset:8][timestamp:8][keyLen:4][key][valueLen:4][value]
     */
    public byte[] toBytes() {
        int keyLen = key != null ? key.length : 0;
        int valLen = value != null ? value.length : 0;
        byte[] bytes = new byte[8 + 8 + 4 + keyLen + 4 + valLen];
        int pos = 0;
        // offset
        for (int i = 7; i >= 0; i--) bytes[pos++] = (byte) (logOffset >>> (i * 8));
        // timestamp
        for (int i = 7; i >= 0; i--) bytes[pos++] = (byte) (timestamp >>> (i * 8));
        // key length + key
        for (int i = 3; i >= 0; i--) bytes[pos++] = (byte) (keyLen >>> (i * 8));
        if (keyLen > 0) { System.arraycopy(key, 0, bytes, pos, keyLen); pos += keyLen; }
        // value length + value
        for (int i = 3; i >= 0; i--) bytes[pos++] = (byte) (valLen >>> (i * 8));
        if (valLen > 0) { System.arraycopy(value, 0, bytes, pos, valLen); }
        return bytes;
    }

    /**
     * 从字节数组反序列化
     */
    public static MessageRecord fromBytes(byte[] data, int offset) {
        MessageRecord rec = new MessageRecord();
        int pos = offset;
        // offset
        long lo = 0;
        for (int i = 0; i < 8; i++) lo = (lo << 8) | (data[pos++] & 0xFF);
        rec.logOffset = lo;
        // timestamp
        long ts = 0;
        for (int i = 0; i < 8; i++) ts = (ts << 8) | (data[pos++] & 0xFF);
        rec.timestamp = ts;
        // key
        int kl = 0;
        for (int i = 0; i < 4; i++) kl = (kl << 8) | (data[pos++] & 0xFF);
        if (kl > 0) { rec.key = new byte[kl]; System.arraycopy(data, pos, rec.key, 0, kl); pos += kl; }
        // value
        int vl = 0;
        for (int i = 0; i < 4; i++) vl = (vl << 8) | (data[pos++] & 0xFF);
        if (vl > 0) { rec.value = new byte[vl]; System.arraycopy(data, pos, rec.value, 0, vl); }
        return rec;
    }

    /**
     * 计算序列化后的字节长度
     */
    public int byteSize() {
        return 8 + 8 + 4 + (key != null ? key.length : 0) + 4 + (value != null ? value.length : 0);
    }

    @Override
    public String toString() {
        return "MessageRecord{offset=" + logOffset + ", key=" + getKeyAsString() + ", value=" + getValueAsString() + "}";
    }
}
