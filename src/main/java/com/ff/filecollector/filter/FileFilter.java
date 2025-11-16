package com.ff.filecollector.filter;

import com.ff.filecollector.model.FileInfo;

/**
 * 文件过滤器接口
 */
public interface FileFilter {
    boolean accept(FileInfo fileInfo);
}