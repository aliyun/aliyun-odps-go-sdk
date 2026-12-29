# MaxCompute ADBC 驱动设计

设计草案 · 2026-11-23

## 首版目标

数据分析应用通过标准 ADBC 接口连接 MaxCompute，执行一条返回结果集的 MaxCompute SQL，按批读取 Arrow。首个消费者选 Python 的 Apache ADBC Driver Manager 和 PyArrow。首发验收平台为 Linux x86_64（glibc）和 CPython 3.13，macOS arm64 用于开发验证。驱动候选版本为 `0.1.0-alpha.1`。 [ADBC Python Driver Manager](https://arrow.apache.org/adbc/25/python/driver_manager.html)

首版覆盖单条 `SELECT`（含 CTE）、查询 schema 预检、无结果 SQL 执行、连接项目内的目录浏览、表级近似行数和跨连接读取结果快照。Arrow 批量写入支持追加到已有托管表和指定分区。访问由 MaxCompute 项目和账号策略授权。长查询和大结果可以取消，空结果保留字段名和类型，读取中断由读流接口返回错误。

## 仓库、模块和取数路径

在 `aliyun/aliyun-odps-go-sdk` 的根目录建立 `adbc/`。驱动使用独立的 Go 模块 `github.com/aliyun/aliyun-odps-go-sdk/adbc`，依赖根 SDK 的公开 API。当前基线为 Go SDK `v1.0.0`（`master@c7ae535`）。 [Go SDK 基线](https://github.com/aliyun/aliyun-odps-go-sdk/commit/c7ae535f0ca2824e137a9c5da537016867f82b44) · [SDK 1.0 迁移](../docs/v1-migration.md)

```text
adbc/
  DESIGN.md
  README.md            构建、连接选项和 Python 查询与写入示例
  go.mod, go.sum       独立模块和固定依赖
  driver/             ADBC 对象、连接选项、查询状态和错误映射
  driver/pkg/         生成的 C ABI 封装与共享库入口
  tests/              Python 契约、Foundry 验证和读取基准
```

Go SDK 负责签名、SQL 作业、Tunnel 路由和 Arrow IPC 解码。驱动负责 ADBC 句柄、取消语义和 Arrow C Stream 的引用。Storage API V2 将同一 SQL 作业的任务结果视为快照，通过 `array.RecordReader` 把服务端的列式 schema 和 batch 交给消费者。 [Go SDK Storage V2](../docs/storage-v2.md#read-a-sql-result) · [ADBC 驱动开发指南](https://arrow.apache.org/adbc/24/driver/authoring.html)

```text
Python / PyArrow
  → ADBC Driver Manager → MaxCompute ADBC C ABI → Go 驱动
  → SubmitSQL → SQLJob.Wait → OpenSQLResult → OpenReaderWithAllocator
  → ArrowArrayStream → PyArrow RecordBatchReader
```

Go API 使用 `github.com/apache/arrow-adbc/go/adbc` `v1.13.0`，SDK 与驱动统一使用 `arrow-go/v18`，当前基线为 `v18.9.0`。按 Apache Arrow 的建议使用 Driver Foundry 的 `driverbase-go` 和 FFI 生成器导出 ADBC 1.1 C ABI。生成器固定 `a29c17f09a66`，从该提交的 `ffitemplate/` 源码目录运行。驱动采用 Foundry External 模式。源码和测试留在 Go SDK 仓库，向 Foundry 申请独立的构建仓库。 [Apache Arrow 驱动开发指南](https://arrow.apache.org/adbc/current/driver/authoring.html) · [Foundry 仓库模式](https://adbc-drivers.org/building-drivers/#repository-modes)

## 连接与查询契约

| Database 选项 | 首版行为 |
| --- | --- |
| `maxcompute.endpoint` | 必填。使用目标项目所在地域的 MaxCompute SQL 服务地址。支持 SDK 的 HTTP / HTTPS endpoint，公开环境示例使用 HTTPS。拒绝 URL 中的用户名、密码、查询参数和 fragment。 |
| `maxcompute.project` | 必填。连接的默认 project，对应 ADBC catalog。 |
| `maxcompute.schema` | 可选。显式设置 SQL 默认 schema。省略时沿用目标项目的默认 SQL 语义。 |
| `maxcompute.tunnel_endpoint`、`maxcompute.storage_quota` | 可选。供 Storage 结果读取和批量写入使用。默认由 SDK 发现 Tunnel endpoint 并选择服务默认配额。 |
| `maxcompute.query_timeout` | 可选。约束 SQL 执行与读流、读取结果分片、Arrow 批量追加的时长。接受 Go duration 字符串、整数秒或浮点秒，零表示使用调用方取消和 SDK 的网络超时。 |
| `maxcompute.hints.<flag>`、`maxcompute.hints_json` | 可选。每次 SQL 提交携带当前 SQL flags。前者设置单个 flag，后者用 JSON 字节串的字符串值替换整组。用 `maxcompute.schema` 指定默认 SQL schema。 |
| 认证 | 第一版从同一组 `ALIBABA_CLOUD_ACCESS_KEY_ID`、`ALIBABA_CLOUD_ACCESS_KEY_SECRET` 及可选的 `ALIBABA_CLOUD_SECURITY_TOKEN` 构建 SDK 签名账号。支持 AK 和显式 STS 凭据。在启动消费者进程前设置凭据，更新凭据后重启该进程。 |

数据库对象保留连接选项。每次 `Open` 读取凭据，通过 `odps.NewClient` 固定项目和 schema，并通过 `storage.Open` 创建 Storage 客户端。目录浏览通过 `Tables().List`、`Tables().Get` 和 `Schemas().List` 传递调用 context。若指定 Tunnel endpoint，授权由实际请求确认。配置错误在发起请求前返回 `INVALID_ARGUMENT`，凭据缺失或无效返回 `UNAUTHENTICATED`。配置示例通过进程环境提供凭据。 [SDK 认证](../odps/account/aliyun_account.go) · [Storage 客户端](../odps/storage/client.go)

查询超时和 SQL flags 均可在 Database、Connection 和 Statement 上读写。创建子句柄时继承父句柄当时的配置，后续各句柄独立修改。Connection 上的类型化选项在连接初始化后设置。

| ADBC 能力 | 首版行为 |
| --- | --- |
| Database / Connection / Statement | 支持创建、释放和顺序复用 statement。标准 autocommit 选项默认 `true`，设为 `false` 返回 `NOT_IMPLEMENTED`。 |
| `Commit` / `Rollback` | MaxCompute 驱动使用 autocommit，手动事务不适用。调用返回 `INVALID_STATE`，与 Foundry Go 套件的断言一致。 |
| `GetInfo` | 返回驱动名、驱动版本、ADBC API 版本及可确定的产品信息，按请求的 info code 过滤。 |
| `GetObjects` / `GetTableTypes` | catalog 限于连接的项目，支持 catalog、schema、表、列四层浏览、搜索模式和表类型过滤。两层项目在服务确认未启用 schema 时使用空名 schema。列返回原始序号、类型名、可空性、注释和已知默认值。 |
| `GetTableSchema` | 复用 Go SDK 的 MaxCompute 类型到 Arrow 映射。字段顺序为普通列、分区列。 |
| `GetStatistics` / `GetStatisticNames` | 为普通非分区托管表返回服务元数据中已有的行数，标记为近似。显式零行数照常返回，未报告的行数省略。当前使用 ADBC 标准统计键。 |
| `SetSqlQuery` / `ExecuteQuery` | 提交一次单条 SQL，等待实例成功后打开结果会话。返回一个 Arrow stream，`rows_affected` 为 `-1`。零行结果同样保留 schema。 |
| `ExecuteSchema` | 用 `EXPLAIN OUTPUT` 预检单条无绑定参数的查询。仅提交解释作业，通过 SQL 作业的内联 JSON 获取列名和类型。 |
| `ExecuteUpdate`，SQL | 提交单条 SQL 并等待作业成功，无结果会话。影响行数返回 `-1`。 |
| `Bind` / `BindStream` / `ExecuteUpdate`，追加 | 把 Arrow 批或流追加到已有托管表或指定分区，Storage API V2 确认提交后返回写入行数。 |
| `ExecutePartitions` / `ReadPartition` | 有数据时提供单分片并保留结果顺序，零行时返回 schema 和空分片列表。描述符记录项目、实例、任务名和快照标识，工作连接在同一项目和 Storage 路由独立签名并恢复快照。 |
| `StatementCancel` / `ConnectionCancel` | 中止 SQL 的等待和拉流、Storage 上传请求，以及连接上的元数据请求与分片读取。服务端实例终止与提交确认见下文。 |
| `Prepare`、SQL 参数绑定、Substrait | 返回 `NOT_IMPLEMENTED`。Python `cursor.execute(sql)` 会尝试 `Prepare`，捕获此状态后继续执行无参数查询。 |

约束、列级统计和多分片并行留待后续。 [ADBC API 定义](https://arrow.apache.org/adbc/current/format/specification.html)

`ExecuteSchema` 与实际查询共享项目、默认 schema、SQL flags 和超时设置。驱动仅在解释作业上把 `odps.sql.select.output.format` 设为 `json`，按服务返回顺序构造 Arrow 字段，字段按可空标注。语句参数和多个 SQL 语句需先由调用方处理。 [MaxCompute EXPLAIN OUTPUT](https://www.alibabacloud.com/help/en/maxcompute/explain-output)

首版 Python 调用示例。 [Python DBAPI 实现](https://github.com/apache/arrow-adbc/blob/apache-arrow-adbc-25/python/adbc_driver_manager/adbc_driver_manager/dbapi.py)

```python
import os

from adbc_driver_manager import dbapi

with dbapi.connect(
    driver=os.environ["MAXCOMPUTE_ADBC_LIBRARY"],
    autocommit=True,
    db_kwargs={
        "maxcompute.endpoint": os.environ["MAXCOMPUTE_ENDPOINT"],
        "maxcompute.project": os.environ["MAXCOMPUTE_PROJECT"],
    },
) as conn, conn.cursor() as cursor:
    cursor.execute("SELECT CAST(1 AS BIGINT) AS id")
    with cursor.fetch_record_batch() as reader:
        for batch in reader:
            print(batch)
```

## Arrow 批量追加

ADBC 通过语句选项设置目标表与写入模式，用 `Bind` 或 `BindStream`
交付 Arrow 数据。C ABI 调用 `AdbcStatementExecuteQuery` 时将输出流指针设为
`NULL`，对应 Go `ExecuteUpdate` 和 Python `cursor.adbc_ingest`。
[ADBC 批量导入](https://arrow.apache.org/adbc/25/format/specification.html#bulk-data-ingestion)

- 显式选择 `append`，目标为已连接项目内的现有托管表。分区表通过 `maxcompute.ingest.partition` 指定一个完整的已有分区。输入 Arrow 的字段名、顺序和类型须匹配表的普通列，且非空列的数组中不能有空值。
- 驱动使用元数据接口检查目标 schema，在首个非空 batch 时创建 Storage 写会话。通过 `CreateStream`、`WriteBatch`、`Close` 和 `CommitStreams` 完成上传和提交。该路径提交的 SQL 作业数为零。全为空批或空流时返回零行。 [Go SDK Storage API V2](../docs/storage-v2.md#read-and-write-tables)
- 提交前失败时尝试终止暂存会话。提交回执丢失时返回提交未确认和 `maxcompute.storage_session_id`，由调用方核对后决定是否重写。每次执行消耗一次绑定。Storage 提交作用于一次上传会话，连接保持 autocommit。
- `create`、`create_append`、`replace` 和临时目标需要另外处理表生命周期。首版通过显式 SQL 路径执行所需 DDL，再对已有目标执行追加。

## 流式读取、取消和诊断

- **保留列式类型。** 以实例读取返回的 IPC schema 为准。验收字段顺序、UTF-8 列名、NULL、整数宽度、字符串、二进制、`DECIMAL(38,18)` 的精度与小数位，以及 `TIMESTAMP` / `TIMESTAMP_NTZ` 的原始单位、时区和值。空结果、跨批次和 LZ4 IPC 都要覆盖。嵌套类型用数组、字典和结构体夹具验证 C 导出，是否纳入对外支持随实服结果确定。 [SDK 实例读取](https://github.com/aliyun/aliyun-odps-go-sdk/blob/125aabdf9222bd6be7b98079a116f9f369664626/odps/storage/read.go)
- **让 C 消费者持有安全的 buffer。** SDK 当前的 `ipc.NewReader(body)` 会使用 Go allocator，即使启用 `mallocator` 构建标签，IPC reader 也要显式传 `ipc.WithAllocator`。优先给 SDK 的 reader 增加可选 allocator 入口，原签名继续委托默认读法。共享库用 Arrow `mallocator` 在解码时分配 C 内存。若某些 buffer 仍由 Go 堆持有，在导出前只复制受影响的 batch，并逐项核验嵌套与 dictionary buffer。只有通过分配器和引用测试才可以说明导出环节无额外复制。 [Arrow IPC 默认 allocator](https://github.com/apache/arrow-go/blob/v18.9.0/arrow/ipc/ipc.go#L97-L139) · [Arrow C Data 导出约束](https://github.com/apache/arrow-go/blob/v18.9.0/arrow/cdata/interface.go#L223-L290)
- **按消费者读取推进。** 每个 statement 同时拥有一个活动结果。调用 `get_next` 时读取下一批，stream 持有 reader 和执行 context。EOF、错误或提前释放收回 HTTP stream，下一次执行使旧 stream 失效。已经移交给调用端的 batch 按各自的 Arrow 引用存活，直到调用端释放。并行查询用独立连接，`Cancel` 可以与正在执行或读流的调用并发。 [ADBC 对象语义](https://arrow.apache.org/adbc/24/format/specification.html#statements) · [Arrow C Stream 规范](https://arrow.apache.org/docs/format/CStreamInterface.html)
- **取消按阶段处理。** SQL 提交、轮询和 HTTP 取数共用一次执行的 context。取消或超时先停止本地等待或读流。等待已知作业时，驱动用独立短超时调用 `SQLJob.Cancel`，终止请求未确认时在错误中说明。提交回执丢失时报告提交结果未知，取得 instance ID 的后续错误带上该 ID，供用户核对作业。 [SDK 作业接口](../odps/sql_job.go)
- **保留可定位的错误。** 用户取消为 `CANCELLED`，超时为 `TIMEOUT`，权限拒绝为 `UNAUTHORIZED`，网络和 IPC 中断为 `IO`，可识别的 SQL 语法错误为 `INVALID_ARGUMENT`。服务请求 ID、instance ID、已识别的服务错误码和失败阶段进入诊断详情。导出前脱敏消息，过滤签名、token、SQL 原文、响应原文和路由 token。读流中断走 Arrow stream 错误回调，调用方能分辨正常 EOF 与部分结果后失败。 [SDK HTTP 错误结构](https://github.com/aliyun/aliyun-odps-go-sdk/blob/125aabdf9222bd6be7b98079a116f9f369664626/odps/restclient/error.go)

## 构建与分发

- 首版分发共享库。发行流程取完整提交源码，创建临时 `go.work` 联编同一提交里的根 SDK 和 `adbc/`。进程通过 ADBC Driver Manager 加载共享库。单独分发 Go 子模块时，需要先给包含所需入口的根 SDK 投放可解析版本。 [Go 子模块与版本标签](https://go.dev/ref/mod#mapping-versions-to-commits)
- 驱动使用 `adbc/v0.1.0-alpha.1` 形式的标签和独立 CI。Linux x86_64 制品由 Foundry 的 manylinux2014 镜像构建，校验平台动态依赖、glibc 2.17 符号上限以及 `AdbcDriverInit`、`AdbcDriverMaxcomputeInit` 两个导出符号。 [Foundry 共享库规范](https://adbc-drivers.org/building-drivers/shared-library-requirements.html)
- Foundry External 模式允许源码留在 Go SDK 仓库。发行 CI 生成包含 `MANIFEST`、共享库和许可证的压缩包，并用 `dbc` 安装到临时目录后按名称 `maxcompute` 加载验证。首个预发行版的审核与签名流程待 Foundry 确认。上架后可通过 `dbc install --pre maxcompute` 或指定完整版本安装。 [Foundry 分发流程](https://adbc-drivers.org/building-drivers/#distribution-packaging) · [dbc 预发行版安装](https://docs.columnar.tech/dbc/guides/installing/#pre-release-versions)

## 实施顺序与验收

### 测试优先的实现顺序

首条测试从 CPython 3.13 用标准 Driver Manager 加载 `.so`，通过 `cursor.execute()` 和 `fetch_record_batch()` 执行 `SELECT CAST(4294967296 AS BIGINT) AS id`。对列名 `id`、Arrow `int64` 和精确值 `4294967296` 作独立断言。后端用本地 TLS 协议夹具，经过正常的连接、SQL 与 Storage API 路径。先看到已加载的驱动因查询能力缺失而失败，再实现足够的路径使该用例通过。随后逐条增加零行保留 schema、保留上一批后继续读和释放、提前关闭、取消、返回首批后截断。 [Foundry BIGINT 用例](https://github.com/adbc-drivers/validation/blob/e4c18a5ccf74dec1efd5b1b11fc6fedd35dc349d/adbc_drivers_validation/queries/type/literal/int64.txtcase)

| 套件 | 接入点 |
| --- | --- |
| Foundry `adbc-drivers/validation` | 通过 `driver_path` 指向 `.so`，通过 `DriverQuirks` 提供连接选项与支持能力。选用 `GetInfo` 与无参数字面量查询，用 `.txtcase` 写 MaxCompute SQL 和预期 Arrow schema、数据。关闭 `select_fixture_setup`，通过 feature flags 声明绑定、导入和目录能力。核对的 `e4c18a5` 要求 Python 3.13+，与首发版本一致。 [Foundry 配置](https://github.com/adbc-drivers/validation/blob/e4c18a5ccf74dec1efd5b1b11fc6fedd35dc349d/adbc_drivers_validation/model.py) · [加载方式](https://github.com/adbc-drivers/validation/blob/e4c18a5ccf74dec1efd5b1b11fc6fedd35dc349d/adbc_drivers_validation/tests/conftest.py#L131-L169) · [Python 依赖](https://github.com/adbc-drivers/validation/blob/e4c18a5ccf74dec1efd5b1b11fc6fedd35dc349d/pyproject.toml#L15-L31) |
| Foundry `driverbase-go/validation` | 选 Database、Connection 生命周期、`GetInfo` 和默认 autocommit 状态的用例，验证公开 Go ADBC 接口。按 `DriverQuirks` 声明首版能力，显式选择符合范围的用例。`TestSQLPrepareSelectNoParams` 调用 `Prepare`，首版的直接查询由 Python 用例覆盖。 [Go 套件](https://github.com/adbc-drivers/driverbase-go/blob/a29c17f09a66fcc25da6e46cadc94825e92d6d16/validation/validation.go) |

### 读取性能基线

复用一份固定 Arrow IPC fixture，按相同批大小、压缩、行宽和消费方式比较 Go SDK Storage V2、Go ADBC、Python Driver Manager 加载 `.so` 三条读取路径。运行前核对 schema、行数和值摘要。分别记录首批耗时、持续读取的行数和 Arrow MiB/s、进程峰值 RSS，以及 Go 的 `allocs/op`。Go 用 `go test -bench -benchmem` 和 `benchstat` 对照版本，Python 用独立进程逐批消费。实服另记录 SQL 到首批的耗时和读流阶段耗时，便于定位服务等待、传输和驱动开销。先积累重复采样的性能基线，PR 验收以稳定的正确性断言为准。 [Foundry 驱动性能案例](https://columnar.tech/blog/adbc-driver-optimization-deep-dive/) · [benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat)

本地运行 `bash tests/run.sh --benchmark -s`。两个场景使用 1,024 行的单批结果和开启 LZ4 的 262,144 行多批结果，三条路径逐批核对字段、行数和整数校验和。吞吐量用 Arrow 逻辑数据大小计算，Go 记录分配量，Python 进程记录峰值 RSS。

| 阶段 | 结果与验收证据 |
| --- | --- |
| 原型 | 用固定依赖在 Linux x86_64 构建共享库，通过首条 Python 查询。用 `GOEXPERIMENT=cgocheck2` 构建的库核验 batch 生命周期、提前关闭和反复执行后释放资源。随后用目标 MaxCompute 项目确认 SQL 提交、空结果和 Tunnel 路由。 |
| 查询闭环（A1） | 同一候选通过适用的契约用例，在实服用 AK 和 STS 验证代表性值、空结果、多批次、权限错误和作业取消。比对 SQL 预期值与 PyArrow schema，并记录大小两组结果的读取性能基线。 |
| 制品交付（A2） | 在独立 Linux 环境下载并校验对应标签的制品，建立干净的 Python 环境，按公开示例载入 `.so` 并查询，留存版本、制品哈希、运行环境和脱敏结果。 |
| 写入闭环（A3） | TLS 夹具验证批与流的写入偏移、提交和提交失败行为，并确认批量追加期间无 SQL 作业。使用本地 Emulator 执行 SQL 建表，以 Arrow 追加并用 SQL 查回精确值。实服验收使用已批准的测试表验证权限和可见性。 |

首轮原型需要确认实际目标项目和数据传输配额、IPC allocator 覆盖、C ABI 生成器的可复现版本，以及公开制品的 glibc 下限。每项用对应环境的证据确定首发支持范围。
