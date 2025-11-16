package com.ff.filecollector.util;

import org.apache.commons.vfs2.FileObject;

import java.io.InputStream;
import java.security.MessageDigest;

/**
 * MD5工具类
 */
public class MD5Util {

    public static String calculateMD5(FileObject file) {
        try (InputStream is = file.getContent().getInputStream()) {
            MessageDigest digest = MessageDigest.getInstance("MD5");
            byte[] buffer = new byte[8192];
            int read;

            while ((read = is.read(buffer)) > 0) {
                digest.update(buffer, 0, read);
            }

            byte[] md5Bytes = digest.digest();
            StringBuilder sb = new StringBuilder();
            for (byte b : md5Bytes) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();

        } catch (Exception e) {
            throw new RuntimeException("计算MD5失败: " + file.getName().getPath(), e);
        }
    }
}