# 服务启动与管理说明

本项目已集成一键启动与停止脚本，适合生产环境部署和日常运维。

## 1. 构建 fat jar

首先，确保已生成包含所有依赖的 fat jar：

```sh
mvn clean package -DskipTests
```

构建成功后，fat jar 路径为：

```
target/grpc-log-distributor-1.0-SNAPSHOT-shaded.jar
```

---

## 2. 启动脚本用法

### 启动全部服务（默认参数）

```sh
./start_all.sh
```
- 启动 gRPC 服务端、主程序、压力测试，日志分别输出到 `grpc_server.log`、`main.log`、`stress.log`
- 压力测试默认参数：300000 8 dcl-test

### 单独启动某个服务

- 启动 gRPC 服务端（可选端口参数，默认50051）：
  ```sh
  ./start_all.sh server [port]
  ```
  例：
  ```sh
  ./start_all.sh server 50052
  ```

- 启动主程序（可加自定义参数，需代码支持）：
  ```sh
  ./start_all.sh main [args...]
  ```

- 启动压力测试（参数依次为：总条数 线程数 topic）：
  ```sh
  ./start_all.sh stress [total] [threads] [topic]
  ```
  例：
  ```sh
  ./start_all.sh stress 1000000 16 dcl-test
  ```

### 错误用法提示

```sh
./start_all.sh foo
# 输出: 用法: ./start_all.sh [server|main|stress] [args...]
```

---

## 3. 日志查看

- gRPC服务端日志：`grpc_server.log`
- 主程序日志：`main.log`
- 压力测试日志：`stress.log`

可用 `tail -f` 实时查看：
```sh
tail -f grpc_server.log
```

---

## 4. 停止所有服务

使用一键停止脚本：
```sh
./stop_all.sh
```
- 会自动查找并 kill 掉所有相关 Java 进程（通过主类名精准匹配）。

---

## 5. 其他建议

- **JDK版本**：确保服务器JDK版本与本地一致（建议JDK 8/11/17）。
- **Kafka/MySQL地址**：如有变动，记得修改配置。
- **端口/防火墙**：gRPC服务端口（如50051）需开放。
- **环境变量**：如需指定`JAVA_HOME`等，提前配置好。
- **脚本可扩展**：如需支持重启、健康检查、状态查询等，可进一步增强脚本。

---

如有更多定制化需求，请联系开发者。 