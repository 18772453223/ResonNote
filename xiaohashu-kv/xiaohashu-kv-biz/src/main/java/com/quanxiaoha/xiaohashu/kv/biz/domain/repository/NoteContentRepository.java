package com.quanxiaoha.xiaohashu.kv.biz.domain.repository;

import com.quanxiaoha.xiaohashu.kv.biz.domain.dataobject.NoteContentDO;
import org.springframework.data.cassandra.repository.CassandraRepository;

import java.util.UUID;

// 声明接口继承repository类，spring会扫描生成代理Bean
public interface NoteContentRepository extends CassandraRepository<NoteContentDO, UUID> {
}
