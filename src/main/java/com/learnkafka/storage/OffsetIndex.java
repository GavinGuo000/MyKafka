package com.learnkafka.storage;

import com.learnkafka.util.FileUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

/**
 * 稀疏偏移索引：offset -> 文件物理 position
 * 间隔采样，不保存每一条 offset，节省索引空间
 */
public class OffsetIndex {
    private static final Logger log = LoggerFactory.getLogger(OffsetIndex.class);

    private static final int INDEX_INTERVAL = 10; // 每隔多少条消息记录一次索引

    private final File indexFile;
    private final List<IndexEntry> entries = new ArrayList<>();
    private int messageCountSinceLastEntry = 0;

    public OffsetIndex(File indexFile) throws IOException {
        this.indexFile = indexFile;
        if (indexFile.exists()) {
            loadIndex();
        }
    }

    /**
     * 添加一个索引条目（间隔采样）
     */
    public void append(long offset, long position) {
        messageCountSinceLastEntry++;
        if (messageCountSinceLastEntry >= INDEX_INTERVAL || entries.isEmpty()) {
            entries.add(new IndexEntry(offset, position));
            messageCountSinceLastEntry = 0;
        }
    }

    /**
     * 查找 offset 对应的文件位置（返回不大于目标 offset 的最大索引条目）
     */
    public IndexEntry lookup(long targetOffset) {
        if (entries.isEmpty()) {
            return new IndexEntry(0, 0);
        }
        IndexEntry result = entries.get(0);
        for (IndexEntry entry : entries) {
            if (entry.offset <= targetOffset) {
                result = entry;
            } else {
                break;
            }
        }
        return result;
    }

    /**
     * 将索引持久化到文件
     */
    public void persist() throws IOException {
        try (DataOutputStream dos = new DataOutputStream(new FileOutputStream(indexFile))) {
            dos.writeInt(entries.size());
            for (IndexEntry entry : entries) {
                dos.writeLong(entry.offset);
                dos.writeLong(entry.position);
            }
        }
    }

    /**
     * 从文件加载索引
     */
    private void loadIndex() throws IOException {
        entries.clear();
        try (DataInputStream dis = new DataInputStream(new FileInputStream(indexFile))) {
            int count = dis.readInt();
            for (int i = 0; i < count; i++) {
                long offset = dis.readLong();
                long position = dis.readLong();
                entries.add(new IndexEntry(offset, position));
            }
        } catch (EOFException e) {
            log.warn("Index file truncated, will rebuild: {}", indexFile);
        }
    }

    public List<IndexEntry> getEntries() { return entries; }

    public File getIndexFile() { return indexFile; }

    /**
     * 索引条目
     */
    public static class IndexEntry {
        public final long offset;
        public final long position;

        public IndexEntry(long offset, long position) {
            this.offset = offset;
            this.position = position;
        }

        @Override
        public String toString() {
            return "IndexEntry{offset=" + offset + ", position=" + position + "}";
        }
    }
}
