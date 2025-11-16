package com.ff.filecollector.filter;

import com.ff.filecollector.model.FileInfo;
import org.apache.commons.lang3.StringUtils;

import java.util.regex.Pattern;

/**
 * 正则表达式文件过滤器
 */
public class RegexFileFilter implements FileFilter {
    private Pattern pattern;

    public RegexFileFilter(String regex) {
        if (StringUtils.isNotBlank(regex)) {
            this.pattern = Pattern.compile(regex);
        }
    }

    @Override
    public boolean accept(FileInfo fileInfo) {
        if (pattern == null) {
            return true;
        }
        return pattern.matcher(fileInfo.getName()).matches();
    }
}