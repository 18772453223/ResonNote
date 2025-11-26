package com.quanxiaoha.framework.common.util;

import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.EncodedResource;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.util.FileCopyUtils;

import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

public final class RedisLuaScriptUtils {

    private static final ConcurrentHashMap<String, String> LUA_SCRIPT_CACHE = new ConcurrentHashMap<>();

    public static<T> T execute(RedisTemplate<String, Object> redisTemplate, Class<T> resultType, String scriptPath, List<String> keys, Object ...args) {
        Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        Objects.requireNonNull(resultType, "resultType must not be null");
        Objects.requireNonNull(scriptPath, "scriptPath must not be null");
        Objects.requireNonNull(keys, "keys must not be null");

        String scriptText = LUA_SCRIPT_CACHE.computeIfAbsent(scriptPath, RedisLuaScriptUtils::loadLuaScriptText);

        DefaultRedisScript<T> redisScript = new DefaultRedisScript<>();
        redisScript.setScriptText(scriptText);
        redisScript.setResultType(resultType);

        return redisTemplate.execute(redisScript, keys, args);
    }

    /**
     * 便捷重载：单个 key
     */
    public static <T> T execute(RedisTemplate<String, Object> redisTemplate,
                             Class<T> resultType,
                             String classpath,
                             String singleKey,
                             Object... args) {
        return execute(redisTemplate, resultType, classpath, List.of(singleKey), args);
    }
    /**
     * 读取 classpath 下的脚本文本
     */
    private static String loadLuaScriptText(String classpath) {
        try {
            Resource resource = new ClassPathResource(classpath);
            EncodedResource encoded = new EncodedResource(resource, StandardCharsets.UTF_8);
            try (Reader reader = encoded.getReader()) {
                return FileCopyUtils.copyToString(reader);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load lua script from classpath: " + classpath, e);
        }
    }
}
