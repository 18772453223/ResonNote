1. 接口里声明属性会默认加上public static final来修饰。
2. ![img.png](img.png)
3. @SneakyThrows会忽略try catch中的异常，直接抛出，将受检异常转换为运行时异常。
4. ![img_1.png](img_1.png)
5. 项目启动执行初始化任务：
   - @PostConstruct：适合简单的初始化逻辑，执行时机较早。
   - ApplicationRunner 和 CommandLineRunner：适合需要访问命令行参数的初始化逻辑，执行时机在 Spring Boot 应用启动完成后。
   - ApplicationReadyEvent 监听器：适合在整个应用准备好后执行的初始化逻辑。
   - SmartInitializingSingleton：适合需要在所有单例 bean 初始化完成后执行的初始化逻辑。
   - InitializingBean：适合需要在 bean 属性设置完成后执行的初始化逻辑。
6. List<RolePermissionDO> selectByRoleIds(@Param("roleIds") List<Long> roleIds);param注解是别名，为了xml的可读性，否则默认用param1,param2...
7. Redis分布式锁场景：在用户认证服务中，我们设计了一个项目启动初始化工具，该工具会将app端所有的权限缓存到redis中。当我们采取集群部署的时候，会出现多个服务器同时写入Redis，故需要锁来避免。
8. Lambda表达式是实现函数式接口的语法糖，从底层来看，consumer接口的accept方法并没有throws Exception，所以必须显示try catch。
9. 在该项目中，用OpenFeign 来实现微服务之间调用，其本质是发送http请求;而有时为了通信效率，采用rpc通信。
10. 在该项目中，上下游的上下文透传主要采用拦截器的方式，例如在网关中拦截请求，获取userId并设置请求头，发送http请求到下游服务中。
11. ![img_2.png](img_2.png)
12. Cassandra集群具有多个节点，每个节点都有自己的数据。在插入数据时候，会取出分区键进行哈希运算，计算出来的token用于判断落在哪个节点上，随后将数据写入该节点，并同时写入循环往下RF-1个节点里，这些节点作为副本节点。所以每个节点里一般都会有其他节点数据，也就是体现了去中心化，副本节点没有主从之分。
13. ![img_3.png](img_3.png)
14. (String)强制类型转换碰见null的时候返回null，但是toString()会报错。
15. ![img_4.png](img_4.png)
16. ![img_5.png](img_5.png)
17. Cassandra 复合分区键![img_6.png](img_6.png)
18. INSERT IGNORE 是 MySQL 的一种插入语法，允许在插入数据时忽略重复记录（例如，违反唯一性约束的记录）。如果插入的数据违反了唯一性约束，它会被忽略，不会抛出异常。可防止消费到重复 MQ 时，抛出的异常被捕获到, 而返回 RECONSUME_LATER, 导致 RocketMQ 重试消费。