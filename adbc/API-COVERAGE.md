# ADBC 1.1 C 接口清单

本文列出当前目录下 MaxCompute 驱动实现的回调。ABI 版本由 `AdbcDriverInitFunc` 的 `version` 参数协商。本文使用与 Go 依赖 `v1.13.0` 一致的 Apache Arrow ADBC 25 头文件。[版本与兼容性](https://arrow.apache.org/adbc/25/format/versioning.html) · [Go 依赖](go.mod) · [核心头文件](https://github.com/apache/arrow-adbc/blob/apache-arrow-adbc-25/c/include/arrow-adbc/adbc.h)

| 统计范围 | 数量 | 对应关系 |
| --- | ---: | --- |
| `AdbcDriver` ABI 1.1 回调 | **56** | ABI 1.0 的 27 项加上 1.1 新增的 29 项，包含驱动级 `release`。 |
| `adbc.h` 公共 C 函数 | **55** | 下表带公共函数名的 55 项。驱动级 `release` 由调用方通过回调表调用。 |
| `adbc_driver_manager.h` 额外声明的公共 C 函数 | **9** | 用于加载驱动、设置加载选项、查找连接配置和解释状态码。 |
| 两个头文件声明的公共 C 函数合计 | **64** | 55 个核心函数加 9 个 Driver Manager 辅助函数。 |

驱动已实现 **50 / 56（89.3%）**。MaxCompute 使用自动提交，手动 `Commit` 和 `Rollback` 不适用，按适用回调计算为 **50 / 54（92.6%）**。每个回调至少有一条实际可用的调用路径就计为已实现，例如有限的选项、近似统计、单分片或指定批量写入模式。默认错误返回与仅注册函数指针均不计入。[本仓 ABI 定义](driver/pkg/adbc.h) · [回调注册](driver/pkg/driver.go) · [首版能力](README.md#adbc-11-coverage)

## 驱动回调

### Database（11 / 11）

| 回调 | 公共 C 函数 | ABI 引入版本 | MaxCompute | 作用与当前行为 |
| --- | --- | --- | --- | --- |
| `DatabaseNew` | `AdbcDatabaseNew` | 1.0 | 已实现 | 分配待初始化的数据库句柄。 |
| `DatabaseSetOption` | `AdbcDatabaseSetOption` | 1.0 | 已实现 | 初始化前通过 uri 或分项参数设置 endpoint、project、schema 等连接配置，并可设置查询超时和 SQL flags。 |
| `DatabaseInit` | `AdbcDatabaseInit` | 1.0 | 已实现 | 验证数据库配置并完成初始化。 |
| `DatabaseRelease` | `AdbcDatabaseRelease` | 1.0 | 已实现 | 释放数据库句柄。 |
| `DatabaseGetOption` | `AdbcDatabaseGetOption` | 1.1 | 已实现 | 读取已配置的连接选项、查询超时和单个 SQL flag。 |
| `DatabaseGetOptionBytes` | `AdbcDatabaseGetOptionBytes` | 1.1 | 已实现 | 以 JSON 字节串读取 SQL flags。 |
| `DatabaseGetOptionDouble` | `AdbcDatabaseGetOptionDouble` | 1.1 | 已实现 | 以浮点秒数读取查询超时。 |
| `DatabaseGetOptionInt` | `AdbcDatabaseGetOptionInt` | 1.1 | 已实现 | 以整数秒数读取整秒的查询超时。 |
| `DatabaseSetOptionBytes` | `AdbcDatabaseSetOptionBytes` | 1.1 | 已实现 | 通过 JSON 字节串替换 SQL flags。 |
| `DatabaseSetOptionDouble` | `AdbcDatabaseSetOptionDouble` | 1.1 | 已实现 | 以浮点秒数设置查询超时。 |
| `DatabaseSetOptionInt` | `AdbcDatabaseSetOptionInt` | 1.1 | 已实现 | 以整数秒数设置查询超时。 |

[数据库配置与初始化](driver/driver.go) · [查询选项](driver/options.go)

### Connection（19 / 21，2 项不适用）

| 回调 | 公共 C 函数 | ABI 引入版本 | MaxCompute | 作用与当前行为 |
| --- | --- | --- | --- | --- |
| `ConnectionNew` | `AdbcConnectionNew` | 1.0 | 已实现 | 分配待初始化的连接句柄。 |
| `ConnectionSetOption` | `AdbcConnectionSetOption` | 1.0 | 已实现 | 设置查询超时、SQL flags 和 `adbc.telemetry.trace_parent`，连接使用 autocommit。 |
| `ConnectionInit` | `AdbcConnectionInit` | 1.0 | 已实现 | 从数据库打开连接，建立已配置项目与 Storage 路由的客户端。 |
| `ConnectionRelease` | `AdbcConnectionRelease` | 1.0 | 已实现 | 关闭连接并释放句柄。 |
| `ConnectionGetInfo` | `AdbcConnectionGetInfo` | 1.0 | 已实现 | 以 Arrow 流返回驱动、后端和 ABI 版本等信息。 |
| `ConnectionGetObjects` | `AdbcConnectionGetObjects` | 1.0 | 已实现 | 在连接项目内分层列出 catalog、schema、表和列，支持深度和过滤条件。 |
| `ConnectionGetTableSchema` | `AdbcConnectionGetTableSchema` | 1.0 | 已实现 | 返回表的 Arrow schema，普通列在分区列之前。 |
| `ConnectionGetTableTypes` | `AdbcConnectionGetTableTypes` | 1.0 | 已实现 | 返回 MaxCompute 的五种表对象类型。 |
| `ConnectionReadPartition` | `AdbcConnectionReadPartition` | 1.0 | 已实现 | 用快照描述符读取一个结果分片，可使用独立鉴权的连接。 |
| `ConnectionCommit` | `AdbcConnectionCommit` | 1.0 | 不适用 | MaxCompute 驱动使用 autocommit，手动提交返回 `INVALID_STATE`。 |
| `ConnectionRollback` | `AdbcConnectionRollback` | 1.0 | 不适用 | MaxCompute 驱动使用 autocommit，手动回滚返回 `INVALID_STATE`。 |
| `ConnectionCancel` | `AdbcConnectionCancel` | 1.1 | 已实现 | 取消进行中的连接级操作，包括元数据请求与分片读取。 |
| `ConnectionGetOption` | `AdbcConnectionGetOption` | 1.1 | 已实现 | 读取 autocommit、当前 catalog、已配置的 schema、查询超时、SQL flag 或 trace parent。 |
| `ConnectionGetOptionBytes` | `AdbcConnectionGetOptionBytes` | 1.1 | 已实现 | 以 JSON 字节串读取连接的 SQL flags。 |
| `ConnectionGetOptionDouble` | `AdbcConnectionGetOptionDouble` | 1.1 | 已实现 | 以浮点秒数读取连接的查询超时。 |
| `ConnectionGetOptionInt` | `AdbcConnectionGetOptionInt` | 1.1 | 已实现 | 以整数秒数读取连接的整秒查询超时。 |
| `ConnectionGetStatistics` | `AdbcConnectionGetStatistics` | 1.1 | 已实现 | 返回表或列统计。当前提供服务已记录的非分区托管表行数，标记为近似值。 |
| `ConnectionGetStatisticNames` | `AdbcConnectionGetStatisticNames` | 1.1 | 已实现 | 返回驱动自定义统计键名称。当前的行数使用标准键，返回符合 schema 的空结果。 |
| `ConnectionSetOptionBytes` | `AdbcConnectionSetOptionBytes` | 1.1 | 已实现 | 通过 JSON 字节串替换连接的 SQL flags。 |
| `ConnectionSetOptionDouble` | `AdbcConnectionSetOptionDouble` | 1.1 | 已实现 | 以浮点秒数设置连接的查询超时。 |
| `ConnectionSetOptionInt` | `AdbcConnectionSetOptionInt` | 1.1 | 已实现 | 以整数秒数设置连接的查询超时。 |

[连接与查询](driver/driver.go) · [元数据](driver/metadata.go) · [统计](driver/statistics.go) · [分片](driver/partitions.go) · [driverbase 默认连接行为](https://github.com/adbc-drivers/driverbase-go/blob/a29c17f09a66/driverbase/connection.go)

### Statement（17 / 20）

| 回调 | 公共 C 函数 | ABI 引入版本 | MaxCompute | 作用与当前行为 |
| --- | --- | --- | --- | --- |
| `StatementNew` | `AdbcStatementNew` | 1.0 | 已实现 | 从已初始化的连接创建语句句柄。 |
| `StatementRelease` | `AdbcStatementRelease` | 1.0 | 已实现 | 释放语句及其结果状态。 |
| `StatementSetOption` | `AdbcStatementSetOption` | 1.0 | 已实现 | 设置查询超时、SQL flags、trace parent 或批量追加选项。 |
| `StatementSetSqlQuery` | `AdbcStatementSetSqlQuery` | 1.0 | 已实现 | 保存 SQL 供执行。 |
| `StatementSetSubstraitPlan` | `AdbcStatementSetSubstraitPlan` | 1.0 | 未实现 | 设置序列化的 Substrait 计划。 |
| `StatementPrepare` | `AdbcStatementPrepare` | 1.0 | 未实现 | 预编译语句。 |
| `StatementBind` | `AdbcStatementBind` | 1.0 | 已实现 | 绑定单个 Arrow 记录批，用于 Storage API V2 批量追加。SQL 参数绑定待支持。 |
| `StatementBindStream` | `AdbcStatementBindStream` | 1.0 | 已实现 | 绑定 Arrow 流，用于 Storage API V2 批量追加。SQL 参数绑定待支持。 |
| `StatementGetParameterSchema` | `AdbcStatementGetParameterSchema` | 1.0 | 未实现 | 返回预编译语句的参数 schema。 |
| `StatementExecuteQuery` | `AdbcStatementExecuteQuery` | 1.0 | 已实现 | 查询路径返回 Arrow 流。C 调用将 `out` 设为 `NULL` 时，执行 SQL 更新或追加已绑定的 Arrow 批次。 |
| `StatementExecutePartitions` | `AdbcStatementExecutePartitions` | 1.0 | 已实现 | 返回结果 schema 和分片描述符。当前非空结果为单分片，空结果的分片列表为空。 |
| `StatementCancel` | `AdbcStatementCancel` | 1.1 | 已实现 | 取消语句执行或结果读取。 |
| `StatementExecuteSchema` | `AdbcStatementExecuteSchema` | 1.1 | 已实现 | 通过 `EXPLAIN OUTPUT` 获取单条查询的列名和类型，映射为 Arrow schema。 |
| `StatementGetOption` | `AdbcStatementGetOption` | 1.1 | 已实现 | 读取查询超时、单个 SQL flag 或 trace parent。 |
| `StatementGetOptionBytes` | `AdbcStatementGetOptionBytes` | 1.1 | 已实现 | 以 JSON 字节串读取语句的 SQL flags。 |
| `StatementGetOptionDouble` | `AdbcStatementGetOptionDouble` | 1.1 | 已实现 | 以浮点秒数读取语句的查询超时。 |
| `StatementGetOptionInt` | `AdbcStatementGetOptionInt` | 1.1 | 已实现 | 以整数秒数读取语句的整秒查询超时。 |
| `StatementSetOptionBytes` | `AdbcStatementSetOptionBytes` | 1.1 | 已实现 | 通过 JSON 字节串替换语句的 SQL flags。 |
| `StatementSetOptionDouble` | `AdbcStatementSetOptionDouble` | 1.1 | 已实现 | 以浮点秒数设置语句的查询超时。 |
| `StatementSetOptionInt` | `AdbcStatementSetOptionInt` | 1.1 | 已实现 | 以整数秒数设置语句的查询超时。 |

Go 的 `ExecuteUpdate` 对应上表 `StatementExecuteQuery` 的无结果调用模式。SQL 更新提交 MaxCompute SQL 作业。批量追加设置语句选项并绑定 Arrow 批次或流，执行时直接上传至 Storage API V2。[C 执行分派](driver/pkg/driver.go) · [批量追加](driver/ingest.go) · [ADBC 批量写入规范](https://arrow.apache.org/adbc/25/format/specification.html#bulk-data-ingestion)

### 错误详情（3 / 3）与驱动释放（0 / 1）

| 回调 | 公共 C 函数 | ABI 引入版本 | MaxCompute | 作用与当前行为 |
| --- | --- | --- | --- | --- |
| `ErrorGetDetailCount` | `AdbcErrorGetDetailCount` | 1.1 | 已实现 | 读取结构化错误详情的数量。 |
| `ErrorGetDetail` | `AdbcErrorGetDetail` | 1.1 | 已实现 | 按索引读取一条错误详情的键和值。 |
| `ErrorFromArrayStream` | `AdbcErrorFromArrayStream` | 1.1 | 已实现 | 由 Arrow 流获取对应的 ADBC 状态和结构化错误。 |
| `release` | 驱动表内回调 | 1.0 | 未注册 | 释放驱动级状态。当前初始化后该槽为空指针。 |

[错误详情的 C 实现](driver/pkg/utils.c) · [流错误与驱动初始化](driver/pkg/driver.go)

## Driver Manager 的 9 个辅助函数

以下符号由 Apache Arrow 的 Driver Manager 提供，驱动覆盖率以 `AdbcDriver` 回调表为分母。[Driver Manager 头文件](https://github.com/apache/arrow-adbc/blob/apache-arrow-adbc-25/c/include/arrow-adbc/adbc_driver_manager.h) · [加载文档](https://arrow.apache.org/adbc/25/format/driver_manifests.html)

| 公共 C 函数 | 作用 |
| --- | --- |
| `AdbcLoadDriver` | 按共享库名称或路径加载驱动，调用指定或默认的初始化入口。 |
| `AdbcFindLoadDriver` | 根据搜索选项查找驱动清单或共享库并加载。 |
| `AdbcLoadDriverFromInitFunc` | 使用调用方已取得的初始化函数加载驱动。 |
| `AdbcDriverManagerDatabaseSetInitFunc` | 为数据库指定驱动初始化函数。 |
| `AdbcDriverManagerDatabaseSetLoadFlags` | 设置驱动查找范围及相对路径处理方式。 |
| `AdbcDriverManagerDatabaseSetAdditionalSearchPathList` | 设置额外的清单搜索目录列表。 |
| `AdbcStatusCodeMessage` | 将 ADBC 状态码转换为可读描述。 |
| `AdbcDriverManagerDatabaseSetProfileProvider` | 为数据库指定自定义连接配置提供器。 |
| `AdbcProfileProviderFilesystem` | 从文件系统加载连接配置，可供自定义提供器回退使用。 |

## 初始化入口与对象回调

- `AdbcDriverInitFunc` 是共享库初始化入口的签名。本驱动构建导出 `AdbcDriverInit` 和 `AdbcDriverMaxcomputeInit`，两者初始化同一张驱动回调表。[初始化约定](https://arrow.apache.org/adbc/25/format/driver_manifests.html) · [导出符号](build.sh)
- `AdbcError.release` 和 `AdbcPartitions.release` 在相应对象上释放资源。[核心头文件](driver/pkg/adbc.h)
- `AdbcConnectionProfileProvider` 是自定义连接配置提供器的签名。它通过输出参数填充 `AdbcConnectionProfile`，对象带有 `release`、`GetDriverName`、`GetOptions`、`GetIntOptions`、`GetDoubleOptions` 五个回调。[连接配置提供器定义](https://github.com/apache/arrow-adbc/blob/apache-arrow-adbc-25/c/include/arrow-adbc/adbc_driver_manager.h)
