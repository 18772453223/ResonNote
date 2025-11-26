package com.quanxiaoha.xiaohashu.oss.biz.factory;

import com.quanxiaoha.xiaohashu.oss.biz.strategy.FileStrategy;
import com.quanxiaoha.xiaohashu.oss.biz.strategy.impl.AliyunOSSFileStrategy;
import com.quanxiaoha.xiaohashu.oss.biz.strategy.impl.MinioFileStrategy;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@RefreshScope
@Configuration
public class FileStrategyFactory {
    @Value("${storage.type}")
    private String fileStrategy;

    @RefreshScope
    @Bean
    public FileStrategy fileStrategy() {
        if (StringUtils.equals(fileStrategy, "minio")) {
            return new MinioFileStrategy();
        } else if (StringUtils.equals(fileStrategy, "aliyun")) {
            return new AliyunOSSFileStrategy();
        }

        throw new IllegalArgumentException("错误的文件存储类型...");
    }
}
