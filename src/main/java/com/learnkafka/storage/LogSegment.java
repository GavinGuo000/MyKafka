package com.learnkafka.storage;

import com.learnkafka.model.MessageRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

/**
 * 日志段：一个 .log 消息文件 + 一个 .index 偏移索引文件
 * 消息顺序追加写入，触发滚动条件时新建下一个 LogSegment
 */
public class LogSegment {
    private static final Logger log = LoggerFactory.getLogger(LogSegment.class);

    private final long baseOffset;   // 该 segment 的起始 offset
    private final File logFile;      // .log 消息文件
    private final OffsetIndex index; // 偏移索引
    private FileOutputStream logStream;
    private long currentSize = 0;    // 当前 log 文件大小

    public LogSegment(File dir, long baseOffset) throws IOException {
        this.baseOffset = baseOffset;
        this.logFile = new File(dir, String.format("%020d.log", baseOffset));
        File indexFile = new File(dir, String.format("%020d.index", baseOffset));
        this.index = new OffsetIndex(indexFile);

        if (logFile.exists()) {
            currentSize = logFile.length();
        }
        this.logStream = new FileOutputStream(logFile, true);
    }

    /**
     * 追加一条消息到日志段
     * @return 消息的 logOffset
     */
    public synchronized long append(MessageRecord record, long nextOffset) throws IOException {
        record.setLogOffset(nextOffset);
        byte[] data = record.toBytes();

        // 记录消息长度前缀 [4字节长度][消息数据]
        byte[] lenBytes = new byte[4];
        int len = data.length;
        lenBytes[0] = (byte) (len >>> 24);
        lenBytes[1] = (byte) (len >>> 16);
        lenBytes[2] = (byte) (len >>> 8);
        lenBytes[3] = (byte) len;

        long position = currentSize;
        logStream.write(lenBytes);
        logStream.write(data);
        logStream.flush();

        currentSize += 4 + data.length;

        // 添加索引
        index.append(nextOffset, position);

        return nextOffset;
    }

    /**
     * 从指定 offset 开始读取消息
     */
    public synchronized List<MessageRecord> read(long startOffset, long endOffset, int maxBytes) throws IOException {
        List<MessageRecord> records = new ArrayList<>();
        OffsetIndex.IndexEntry entry = index.lookup(startOffset);

        try (RandomAccessFile raf = new RandomAccessFile(logFile, "r")) {
            raf.seek(entry.position);
            int bytesRead = 0;

            while (raf.getFilePointer() < raf.length() && bytesRead < maxBytes) {
                // 读取消息长度
                if (raf.getFilePointer() + 4 > raf.length()) break;
                int len = raf.readInt();
                if (len <= 0 || raf.getFilePointer() + len > raf.length()) break;

                byte[] data = new byte[len];
                raf.readFully(data);
                bytesRead += 4 + len;

                MessageRecord rec = MessageRecord.fromBytes(data, 0);

                if (rec.getLogOffset() >= endOffset) break;
                if (rec.getLogOffset() >= startOffset) {
                    records.add(rec);
                }
            }
        }
        return records;
    }

    /**
     * 获取文件大小
     */
    public long getSize() {
        return currentSize;
    }

    public long getBaseOffset() {
        return baseOffset;
    }

    public File getLogFile() {
        return logFile;
    }

    public OffsetIndex getIndex() {
        return index;
    }

    /**
     * 持久化索引
     */
    public void persistIndex() throws IOException {
        index.persist();
    }

    /**
     * 刷盘
     */
    public synchronized void flush() throws IOException {
        logStream.flush();
        logStream.getFD().sync();
    }

    /**
     * 关闭 segment
     */
    public synchronized void close() throws IOException {
        if (logStream != null) {
            logStream.flush();
            logStream.close();
            logStream = null;
        }
        index.persist();
    }

    @Override
    public String toString() {
        return "LogSegment{baseOffset=" + baseOffset + ", size=" + currentSize + ", file=" + logFile.getName() + "}";
    }
}
