package com.ff.filecollector.util;

import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.FileType;

import java.text.DecimalFormat;

/**
 * 文件工具类
 */
public class FileUtils {

    private static final String[] SIZE_UNITS = {"B", "KB", "MB", "GB", "TB"};
    private static final DecimalFormat SIZE_FORMAT = new DecimalFormat("#,##0.00");

    /**
     * 格式化文件大小
     */
    public static String formatFileSize(long size) {
        if (size <= 0) return "0 B";

        int digitGroups = (int) (Math.log10(size) / Math.log10(1024));
        return SIZE_FORMAT.format(size / Math.pow(1024, digitGroups)) + " " + SIZE_UNITS[digitGroups];
    }

    /**
     * 获取文件扩展名
     */
    public static String getFileExtension(String fileName) {
        if (fileName == null || fileName.lastIndexOf('.') == -1) {
            return "";
        }
        return fileName.substring(fileName.lastIndexOf('.') + 1).toLowerCase();
    }

    /**
     * 检查文件对象是否可读
     */
    public static boolean isReadable(FileObject file) {
        try {
            return file.exists() &&
                    file.getType() == FileType.FILE &&
                    file.isReadable();
        } catch (FileSystemException e) {
            return false;
        }
    }

    /**
     * 安全的关闭文件对象
     */
    public static void closeQuietly(FileObject file) {
        if (file != null) {
            try {
                file.close();
            } catch (FileSystemException e) {
                // 忽略关闭异常
            }
        }
    }
}