package com.learnkafka.util;

import java.io.*;
import java.nio.file.*;

/**
 * 文件工具类
 */
public class FileUtil {

    /**
     * 确保目录存在，不存在则创建
     */
    public static void ensureDir(File dir) throws IOException {
        if (!dir.exists()) {
            if (!dir.mkdirs()) {
                throw new IOException("Failed to create directory: " + dir.getAbsolutePath());
            }
        }
    }

    /**
     * 删除目录及其内容
     */
    public static void deleteDir(File dir) throws IOException {
        if (dir.exists()) {
            Files.walkFileTree(dir.toPath(), new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, java.nio.file.attribute.BasicFileAttributes attrs) throws IOException {
                    Files.delete(file);
                    return FileVisitResult.CONTINUE;
                }
                @Override
                public FileVisitResult postVisitDirectory(Path d, IOException exc) throws IOException {
                    Files.delete(d);
                    return FileVisitResult.CONTINUE;
                }
            });
        }
    }

    /**
     * 将 int 转为 4 字节数组（大端）
     */
    public static byte[] intToBytes(int val) {
        return new byte[]{
                (byte) (val >>> 24), (byte) (val >>> 16),
                (byte) (val >>> 8), (byte) val
        };
    }

    /**
     * 从字节数组读取 int（大端）
     */
    public static int bytesToInt(byte[] data, int offset) {
        return ((data[offset] & 0xFF) << 24) |
               ((data[offset + 1] & 0xFF) << 16) |
               ((data[offset + 2] & 0xFF) << 8) |
               (data[offset + 3] & 0xFF);
    }

    /**
     * 将 long 转为 8 字节数组（大端）
     */
    public static byte[] longToBytes(long val) {
        byte[] bytes = new byte[8];
        for (int i = 7; i >= 0; i--) {
            bytes[i] = (byte) (val & 0xFF);
            val >>>= 8;
        }
        return bytes;
    }

    /**
     * 从字节数组读取 long（大端）
     */
    public static long bytesToLong(byte[] data, int offset) {
        long val = 0;
        for (int i = 0; i < 8; i++) {
            val = (val << 8) | (data[offset + i] & 0xFF);
        }
        return val;
    }
}
