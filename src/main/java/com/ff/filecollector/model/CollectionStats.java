package com.ff.filecollector.model;

import java.util.Date;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 文件采集统计信息
 * 用于记录采集过程的详细统计指标
 */
public class CollectionStats {
    // 基础统计
    private final AtomicLong totalFilesFound = new AtomicLong(0);      // 发现的总文件数
    private final AtomicLong totalFilesCollected = new AtomicLong(0);  // 成功采集的文件数
    private final AtomicLong totalFilesSkipped = new AtomicLong(0);    // 跳过的文件数
    private final AtomicLong totalErrors = new AtomicLong(0);          // 错误数量
    private final AtomicLong totalWarnings = new AtomicLong(0);        // 警告数量

    // 大小统计
    private final AtomicLong totalSize = new AtomicLong(0);             // 总文件大小（字节）
    private final AtomicLong largestFileSize = new AtomicLong(0);      // 最大文件大小
    private final AtomicLong smallestFileSize = new AtomicLong(Long.MAX_VALUE); // 最小文件大小

    // 时间统计
    private Date startTime;          // 开始时间
    private Date endTime;            // 结束时间
    private long elapsedTime;        // 总耗时（毫秒）

    // 性能统计
    private double filesPerSecond;   // 文件处理速度（个/秒）
    private double bytesPerSecond;   // 数据处理速度（字节/秒）

    // 目录统计
    private final AtomicLong totalDirectories = new AtomicLong(0);     // 处理的目录数

    public CollectionStats() {
        this.startTime = new Date();
    }

    // ========== 统计方法 ==========

    public void incrementFilesFound() {
        totalFilesFound.incrementAndGet();
    }

    public void incrementFilesCollected() {
        totalFilesCollected.incrementAndGet();
    }

    public void incrementFilesSkipped() {
        totalFilesSkipped.incrementAndGet();
    }

    public void incrementErrors() {
        totalErrors.incrementAndGet();
    }

    public void incrementWarnings() {
        totalWarnings.incrementAndGet();
    }

    public void incrementDirectories() {
        totalDirectories.incrementAndGet();
    }

    public void addFileSize(long size) {
        totalSize.addAndGet(size);

        // 更新最大文件大小
        if (size > largestFileSize.get()) {
            largestFileSize.set(size);
        }

        // 更新最小文件大小
        if (size < smallestFileSize.get() && size > 0) {
            smallestFileSize.set(size);
        }
    }

    public void finish() {
        this.endTime = new Date();
        this.elapsedTime = endTime.getTime() - startTime.getTime();

        // 计算速度
        if (elapsedTime > 0) {
            this.filesPerSecond = (totalFilesCollected.get() * 1000.0) / elapsedTime;
            this.bytesPerSecond = (totalSize.get() * 1000.0) / elapsedTime;
        }
    }

    // ========== Getter 方法 ==========

    public long getTotalFilesFound() { return totalFilesFound.get(); }
    public long getTotalFilesCollected() { return totalFilesCollected.get(); }
    public long getTotalFilesSkipped() { return totalFilesSkipped.get(); }
    public long getTotalErrors() { return totalErrors.get(); }
    public long getTotalWarnings() { return totalWarnings.get(); }
    public long getTotalSize() { return totalSize.get(); }
    public long getLargestFileSize() { return largestFileSize.get(); }
    public long getSmallestFileSize() {
        return smallestFileSize.get() == Long.MAX_VALUE ? 0 : smallestFileSize.get();
    }
    public Date getStartTime() { return startTime; }
    public Date getEndTime() { return endTime; }
    public long getElapsedTime() { return elapsedTime; }
    public double getFilesPerSecond() { return filesPerSecond; }
    public double getBytesPerSecond() { return bytesPerSecond; }
    public long getTotalDirectories() { return totalDirectories.get(); }

    // ========== 工具方法 ==========

    public String getFormattedElapsedTime() {
        long seconds = elapsedTime / 1000;
        long minutes = seconds / 60;
        long hours = minutes / 60;

        if (hours > 0) {
            return String.format("%d小时%d分%d秒", hours, minutes % 60, seconds % 60);
        } else if (minutes > 0) {
            return String.format("%d分%d秒", minutes, seconds % 60);
        } else {
            return String.format("%.1f秒", elapsedTime / 1000.0);
        }
    }

    public String getFormattedSize() {
        return formatFileSize(totalSize.get());
    }

    public String getFormattedSpeed() {
        return String.format("%.1f 文件/秒, %s/秒",
                filesPerSecond, formatFileSize((long) bytesPerSecond));
    }

    private String formatFileSize(long size) {
        if (size < 1024) return size + " B";
        if (size < 1024 * 1024) return String.format("%.1f KB", size / 1024.0);
        if (size < 1024 * 1024 * 1024) return String.format("%.1f MB", size / (1024.0 * 1024.0));
        return String.format("%.1f GB", size / (1024.0 * 1024.0 * 1024.0));
    }

    @Override
    public String toString() {
        return String.format(
                "采集统计: %d个文件(成功:%d, 跳过:%d, 错误:%d), 大小:%s, 耗时:%s, 速度:%s",
                totalFilesFound.get(), totalFilesCollected.get(), totalFilesSkipped.get(),
                totalErrors.get(), getFormattedSize(), getFormattedElapsedTime(), getFormattedSpeed()
        );
    }
}