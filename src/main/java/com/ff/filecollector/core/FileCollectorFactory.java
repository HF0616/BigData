package com.ff.filecollector.core;

import com.ff.filecollector.core.config.CollectorConfig;
import com.ff.filecollector.core.config.FTPConfig;
import org.apache.commons.vfs2.FileSystemOptions;
import org.apache.commons.vfs2.provider.ftp.FtpFileSystemConfigBuilder;
import org.apache.commons.vfs2.provider.sftp.SftpFileSystemConfigBuilder;

/**
 * 文件采集器工厂类
 */
public class FileCollectorFactory {

    /**
     * 创建本地文件采集器
     */
    public static VFSFileCollector createLocalCollector(CollectorConfig config) {
        return new VFSFileCollector(new FileSystemOptions(), config);
    }

    /**
     * 创建FTP文件采集器
     */
    public static VFSFileCollector createFTPCollector(FTPConfig ftpConfig, CollectorConfig config) {
        FileSystemOptions opts = new FileSystemOptions();

        FtpFileSystemConfigBuilder.getInstance().setUserDirIsRoot(opts, false);
        FtpFileSystemConfigBuilder.getInstance().setPassiveMode(opts, ftpConfig.isPassiveMode());
        FtpFileSystemConfigBuilder.getInstance().setConnectTimeout(opts, ftpConfig.getConnectTimeout());
        FtpFileSystemConfigBuilder.getInstance().setDataTimeout(opts, ftpConfig.getSocketTimeout());

        // 设置用户名和密码（在实际使用中需要通过其他方式设置认证）

        return new VFSFileCollector(opts, config);
    }

    /**
     * 创建SFTP文件采集器
     */
    public static VFSFileCollector createSFTPCollector(FTPConfig sftpConfig, CollectorConfig config) {
        FileSystemOptions opts = new FileSystemOptions();

        SftpFileSystemConfigBuilder.getInstance().setUserDirIsRoot(opts, false);
        SftpFileSystemConfigBuilder.getInstance().setTimeout(opts, sftpConfig.getConnectTimeout());

        // 可以设置身份验证信息

        return new VFSFileCollector(opts, config);
    }
}