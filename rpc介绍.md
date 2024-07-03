# 1 特性

* Rpc 请求应答使用protobuf3序列化
* RpcClient端和RpcServer不需要同时引用服务接口，降低耦合
* 支持全异步模式，不支持同步，使用java CompletableFuture 编码简单
* 自定义的协议，每个请求有一个全局唯一的trackerId, 方便以后排查问题
* 集群采用Nacos服务注册，简化了集群下服务管理（注册，变更）代码编写
* 负载均衡算法暂时只支持一致性哈希算法
* 使用javassist 生成服务代理类，rpc请求到达后，避免使用反射调用服务方法
* oneway模式，不关心应答请求，发送了就行
* Rpc 后端调用的服务参数和应答类型可以是java基础类型和protobuf类型

# 2 协议

## 2.1 RpcMsg

* 远程调用传输协议, 封装了RpcRequest,RpcRespons,Ping,Pong,是四个指令的外壳
* 注意大B 小b
* 严格按照编号顺序解析
* 根据RpcMsg的command具体值,解析payload为对应的指令

| 编号 | 字节       | 描述      | 描述                                           |
| ---- | ---------- | --------- | ---------------------------------------------- |
| 1    | 2B         | Magic     | 魔数字，标识是否是rpc传输协议                  |
| 2    | 4b         | version   | 版本，基本不用考虑，为以后升级兼容做准备       |
| 3    | 4b         | command   | 协议一共有四种指令request, response,ping, pong |
| 4    | 1B         | serialize | 1.proto， 暂时只支持proto序列化的payload       |
| 5    | 2B         | Length    | payload长度, 最大2字节长度                     |
| 6    | 8B         | requestId | 全局唯一的请求标识                             |
| 7    | 。。。。。 | payload   | 序列化内容                                     |

* command

| 指令        | 值   |
| ----------- | ---- |
| RpcRequest  | 1    |
| RpcResponse | 2    |
| RpcPing     | 3    |
| RpcPong     | 4    |

* requestId

异步情况下通过requestId,标识request对应的response

# 2.2 RpcRequest

* Protobuf3 描述的rpc请求指令

| 编号 | 属性名字  | 类型   | 描述                            |
| ---- | --------- | ------ | ------------------------------- |
| 1    | trackerId | long   | 集群下串联所有请求的唯一标识    |
| 2    | service   | string | 服务名字                        |
| 3    | method    | string | 调用方法名字                    |
| 4    | args      | any    | 请求参数，数据类型Protobuf3 Any |

* trackerId

集群下多个服务，从发起端能够串联所有服务的请求应答标识，也可以从客户端发起，整体业务，方便排查

## 2.3 RpcResponse

| 编号 | 属性      | 类型   | 描述                   |
| ---- | --------- | ------ | ---------------------- |
| 1    | trackerId | long   | 串联所有请求的唯一标识 |
| 2    | status    | int    | 0成功， 1失败          |
| 3    | result    | any    | 返回值                 |
| 4    | reason    | string | 失败原因               |

* status 

成功情况下reason 是null,  失败情况是异常堆栈

* trackeId

同RpcRequest相同

## 2.3 RpcPing 和 RpcPong

* 连接保活

由于Rpc请求在深夜可能没有调用，系统的tcp层通常设置连接空闲2小时，不增加ping/pong机制,可能连接被断开后，调用端无法感知，导致新的请求会失败。

* playload

RpcPing, RpcPong 在RpcMsg command做指令识别，playload为null, length为0

# 3 调用实例

## 3.1 声明服务

* 声明参数和返回值类型

可以声明使用java基础类型参数的和protobuf3描述的参数类型

* 使用java注解声明

服务注册时通过扫描@RpcService和@RpcMethod, 利用javassist生成服务代理方法，避免反射调用。

* 规则
  * 当前阶段只支持一个参数
  * 应答可以为void

### 3.1.1 声明java 基础类型的服务

~~~java
import org.octopus.rpc.server.anno.RpcMethod;
import org.octopus.rpc.server.anno.RpcService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@RpcService(name = "demo")
public class ServiceDemo {
        
        private static final Logger LOGGER = LoggerFactory.getLogger(ServiceDemo.class);
    
    @RpcMethod(name = "testString")
    public String test(int name) {
        LOGGER.info("invoke: param is: {}", name);
        return "hello: " + name;
    }
  
        @RpcMethod(name = "testVoid")
    public void oneway(int count) {
        LOGGER.info("invoke: param is: {}", count);
    }
  
}
~~~

### 3.1.2 声明protobuf 描述的服务

~~~java
import org.octopus.rpc.server.anno.RpcMethod;
import org.octopus.rpc.server.anno.RpcService;
import org.octopus.proto.service.auth.Authservice;


@RpcService(name = "authService")
public class AuthService {
  
    @RpcMethod(name = "auth")
    public Authservice.AuthResult auth(Authservice.UserMessage  userMessage) {
      
    }
}
~~~

## 3.2 服务注册，启动

~~~java
package org.octopus.server;

import org.octopus.db.SessionFactoryUtil;
import org.octopus.rpc.cluster.RpcClusterFactory;
import org.octopus.rpc.cluster.RpcServiceLocator;
import org.octopus.rpc.server.RpcServer;
import org.octopus.rpc.service.RpcProxyManager;
import org.octopus.server.config.ServerConfigManager;
import org.octopus.server.service.AuthService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class GameServer {

    private static final Logger LOGGER = LoggerFactory.getLogger(GameServer.class);

    public void start() throws IOException {
        //注册服务
        RpcProxyManager rpcProxyManager = new RpcProxyManager();
        rpcProxyManager.register(new AuthService());

        //初始化数据库
        SessionFactoryUtil.getInstance().init();

        //启动rpc 监听端口，
        try (RpcServiceLocator rpcServiceLocator = new RpcServiceLocator();
             RpcServer rpcServer = new RpcServer(ServerConfigManager.getInstance().getServerPort(), rpcProxyManager, rpcServiceLocator)) {

            //初始化集群
            rpcServiceLocator.connectCluster(ServerConfigManager.getInstance().getServiceRegistrationAddr());
            RpcClusterFactory.init(rpcServiceLocator);

            rpcServer.start(true);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    rpcServiceLocator.close();
                } catch (Exception e) {
                    LOGGER.error("rpc service locator close err", e);
                }

                try {
                    rpcServer.close();
                } catch (Exception e) {
                    LOGGER.error("server close err", e);
                }
            }));
        } catch (IOException | InterruptedException e) {
            LOGGER.error("server start err", e);
            Thread.currentThread().interrupt();
        }
    }

    public static void main(String[] args) {
        GameServer gameServer = new GameServer();
        try{
            gameServer.start();
        }catch (Exception e){
            LOGGER.error("server start err", e);
            System.exit(1);
        }
    }
}

~~~

## 3.3 服务调用

~~~java
package org.octopus.gateway.server;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.octopus.proto.rpc.Rpc;
import org.octopus.proto.service.auth.Authservice;
import org.octopus.rpc.client.RpcClient;
import org.octopus.rpc.cluster.BalanceType;
import org.octopus.rpc.cluster.RpcClusterFactory;
import org.octopus.rpc.exception.RpcClientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

public class AuthProxy {

    private static final Logger LOGGER = LoggerFactory.getLogger(AuthProxy.class);

    private AuthProxy() {
    }

    public static CompletableFuture<Authservice.AuthResult> auth(String device, String name, byte[] password) throws RpcClientException {
        LOGGER.info("mqtt conn: {}\t{}\t{}", device, name, password);

        // 构造请求参数
        Authservice.UserMessage userMessage = Authservice.UserMessage.newBuilder()
                .setDevice(device)
                .setName(name)
                .setPassword(ByteString.copyFrom(password))
                .build();

        // 构造请求
        Rpc.RpcRequest rpcRequest = Rpc.RpcRequest.newBuilder()
                .setService("authService")
                .setMethod("auth")
                .addArgs(Any.pack(userMessage))
                .build();

        // 调用远程服务
        RpcClient rpcClient = RpcClusterFactory.getRpcClient("authService", BalanceType.HASH, device);
        CompletableFuture<Rpc.RpcResponse> respFuture = rpcClient.call(rpcRequest);

        //异常处理
        respFuture.exceptionally(e -> {
            LOGGER.error("{}\t{}", device, e.getMessage());
            return null;
        });

        //转换返回值
        return respFuture.thenApplyAsync(rpcResponse -> {
            if (rpcResponse == null) {
                throw new CompletionException(new RpcClientException("rpc response is null"));
            }

            LOGGER.info("rpc response: {}", rpcResponse.getStatus().name());
            
            //rpc调用出错
            if (rpcResponse.getStatus() != Rpc.RpcStatus.OK) {
                LOGGER.error("{}\trpc error: {}\t{}", device, rpcResponse.getStatus(), rpcResponse.getReason());
                throw new CompletionException(rpcResponse.getStatus().name(), new RpcClientException(rpcResponse.getReason()));
            }

            try {
                return rpcResponse.getResult().unpack(Authservice.AuthResult.class);
            } catch (InvalidProtocolBufferException e) {
                throw new CompletionException(e);
            }
        });
    }
}

~~~

