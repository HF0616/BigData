package com.ff.filecollector.model.kafka;

/**
 * 文件操作类型枚举
 */
public enum FileOperation {
    CREATED,    // 文件创建
    MODIFIED,   // 文件修改
    DELETED,    // 文件删除
    MOVED,      // 文件移动
    COPIED,     // 文件复制
    SCANNED     // 文件扫描（采集）
}