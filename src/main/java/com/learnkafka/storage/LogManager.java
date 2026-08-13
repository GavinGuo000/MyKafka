package com.learnkafka.storage;

import com.learnkafka.model.MessageRecord;
import com.learnkafka.util.FileUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 日志管理器：管理该副本上全部 LogSegment 集合
 * 负责 segment 滚动、清理、查找 offset
 */
public class LogManager {
    private static final Logger log = LoggerFactory.getLogger(LogManager.class);

    private static final long DEFAULT_SEGMENT_SIZE = 1024 * 1024; // 1MB 触发 segment 滚动

    private final File logDir;
    private final long segmentSizeThreshold;
    private final FlushPolicy flushPolicy;
    private final CopyOnWriteArrayList<LogSegment> segments = new CopyOnWriteArrayList<>();
    private final AtomicLong nextOffset = new AtomicLong(0); // 下一条消息的 offset (LEO)

    public LogManager(File logDir, FlushPolicy flushPolicy) throws IOException {
        this(logDir, flushPolicy, DEFAULT_SEGMENT_SIZE);
    }

    public LogManager(File logDir, FlushPolicy flushPolicy, long segmentSizeThreshold) throws IOException {
        this.logDir = logDir;
        this.flushPolicy = flushPolicy;
        this.segmentSizeThreshold = segmentSizeThreshold;
        FileUtil.ensureDir(logDir);
        loadSegments();
    }

    /**
     * 加载磁盘上已有的 LogSegment
     */
    private void loadSegments() throws IOException {
        File[] logFiles = logDir.listFiles((dir, name) -> name.endsWith(".log"));
        if (logFiles == null || logFiles.length == 0) {
            // 创建初始 segment
            LogSegment seg = new LogSegment(logDir, 0);
            segments.add(seg);
            return;
        }

        Arrays.sort(logFiles);
        for (File f : logFiles) {
            String name = f.getName().replace(".log", "");
            long baseOffset = Long.parseLong(name);
            LogSegment seg = new LogSegment(logDir, baseOffset);
            segments.add(seg);
        }

        // 恢复 nextOffset：扫描最后一个 segment 获取最大 offset
        recoverNextOffset();
    }

    /**
     * 恢复 nextOffset (LEO)
     */
    private void recoverNextOffset() throws IOException {
        if (segments.isEmpty()) {
            nextOffset.set(0);
            return;
        }
        LogSegment lastSegment = segments.get(segments.size() - 1);
        List<MessageRecord> records = lastSegment.read(0, Long.MAX_VALUE, Integer.MAX_VALUE);
        if (records.isEmpty()) {
            nextOffset.set(lastSegment.getBaseOffset());
        } else {
            long maxOffset = records.get(records.size() - 1).getLogOffset();
            nextOffset.set(maxOffset + 1);
        }
        log.info("Recovered LEO={} for {}", nextOffset.get(), logDir);
    }

    /**
     * 追加消息列表
     * @return 写入的起始 offset
     */
    public long append(List<MessageRecord> records) throws IOException {
        long baseOffset = nextOffset.get();

        for (MessageRecord rec : records) {
            LogSegment activeSegment = getActiveSegment();
            long offset = activeSegment.append(rec, nextOffset.getAndIncrement());

            // 判断是否需要滚动
            if (activeSegment.getSize() >= segmentSizeThreshold) {
                rollNewSegment();
            }
        }

        // 刷盘策略
        if (flushPolicy.shouldFlush(records.size())) {
            getActiveSegment().flush();
        }

        return baseOffset;
    }

    /**
     * 从指定 offset 读取消息
     * @param startOffset 起始 offset
     * @param maxMessages 最大消息数
     * @param maxBytes 最大字节数
     * @param highWatermark 高水位，不能超过
     */
    public List<MessageRecord> read(long startOffset, int maxMessages, int maxBytes, long highWatermark) throws IOException {
        List<MessageRecord> result = new ArrayList<>();
        long endOffset = Math.min(startOffset + maxMessages, highWatermark);

        for (LogSegment seg : segments) {
            if (seg.getBaseOffset() > endOffset) break;
            List<MessageRecord> records = seg.read(startOffset, endOffset, maxBytes);
            result.addAll(records);
            if (result.size() >= maxMessages) break;
        }
        return result;
    }

    /**
     * 获取当前活跃的 segment（最后一个）
     */
    private LogSegment getActiveSegment() {
        return segments.get(segments.size() - 1);
    }

    /**
     * 滚动创建新 segment
     */
    private void rollNewSegment() throws IOException {
        getActiveSegment().close();
        long newBaseOffset = nextOffset.get();
        LogSegment newSegment = new LogSegment(logDir, newBaseOffset);
        segments.add(newSegment);
        log.info("Rolled new segment at offset {} in {}", newBaseOffset, logDir);
    }

    /**
     * 删除旧 segment（简单日志清理）
     */
    public void deleteOldSegments(long beforeOffset) throws IOException {
        Iterator<LogSegment> it = segments.iterator();
        while (it.hasNext()) {
            LogSegment seg = it.next();
            // 保留最后一个 segment
            if (seg == getActiveSegment()) break;
            if (seg.getBaseOffset() < beforeOffset) {
                seg.close();
                seg.getLogFile().delete();
                seg.getIndex().getIndexFile().delete();
                it.remove();
                log.info("Deleted old segment: {}", seg);
            }
        }
    }

    /**
     * 获取 LEO (Log End Offset)
     */
    public long getLogEndOffset() {
        return nextOffset.get();
    }

    public File getLogDir() { return logDir; }

    public List<LogSegment> getSegments() { return Collections.unmodifiableList(segments); }

    /**
     * 关闭所有 segment
     */
    public void close() throws IOException {
        for (LogSegment seg : segments) {
            seg.close();
        }
    }
}
