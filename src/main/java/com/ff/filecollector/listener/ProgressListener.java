package com.ff.filecollector.listener;

/**
 * 进度监听器
 */
public interface ProgressListener {
    void onProgress(int current, int total, long currentSize, long totalSize);
    void onStarted();
    void onFinished();
}