package com.ff.filecollector.filter;

import com.ff.filecollector.model.FileInfo;

/**
 * 文件大小过滤器
 */
public class SizeFileFilter implements FileFilter {
    private long minSize;
    private long maxSize;

    public SizeFileFilter(long minSize, long maxSize) {
        this.minSize = minSize;
        this.maxSize = maxSize;
    }

    @Override
    public boolean accept(FileInfo fileInfo) {
        if (fileInfo.isDirectory()) {
            return true;
        }

        long size = fileInfo.getSize();
        return size >= minSize && size <= maxSize;
    }
}