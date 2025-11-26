package com.quanxiaoha.xiaohashu.distributed.id.generator.api;

import com.quanxiaoha.xiaohashu.distributed.id.generator.constant.ApiConstants;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;

@FeignClient(name = ApiConstants.SERVICE_NAME)
public interface DistributedIdGeneratorFeignApi {
    /**
     * 前缀
     */
    String prefix = "id/";

    /*
     * segment获取id
     * @param key
     * @return
     */
    @PostMapping(prefix + "/segment/get/{key}")
    String getSegmentId (@PathVariable("key") String key);

    /*
     * snowflake获取id
     * @param key
     * @return
     */
    @PostMapping(prefix + "/snowflake/get/{key}")
    String getSnowflakeId (@PathVariable("key") String key);
}
