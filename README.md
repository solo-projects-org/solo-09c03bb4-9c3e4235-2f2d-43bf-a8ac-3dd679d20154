# 铸件缺陷数仓入仓接口

按批号接收 Arrow IPC 流，把字典编码的缺陷名就地解析成整数码明细，并用一份
只增不改的码表保证「同名同码、已发码不换义」。

## 关键设计

### 同一流内不同段的下标含义不同

Arrow IPC 流的每个 record batch 自带字典（或相对上一段的增量）。下面是本仓库
`scripts/make_demo_stream.py` 生成的真实数据：

| 段 | 字典 | 下标 0 的含义 |
|----|------|---------------|
| 0 | `["气孔", "砂眼"]` | 气孔 |
| 1 | `["缩松"]` | 缩松 |
| 2 | `["气孔", "夹渣"]` | 气孔 |

服务**逐段**通过该段自己的字典把下标解析成名字后再入库，绝不把各段拼起来按同一
张字典解码。解析出的名字立即映射到全局整数码，明细表只存「段号 + 段内行号 +
本地名 id」，本地名 id 在提交事务里才挂上全局码。

### 码表只增不改

`defect_code(code, name)` 以 `name` 唯一；写入用「查不到就取 `MAX(code)+1`」，
并用触发器禁止 UPDATE/DELETE。因此：

- 同一缺陷名在任何批次、任何产线、任何时间都得到同一个码；
- 已经发出去的码永远不会被改成别的名字；
- 空缺陷名不参与编码，明细里保持 `NULL`。

### 换报原子生效

一次入仓分两段：

1. **staging**：明细和「本批用到的名字」写入 `detail` / `import_name`，
   两者都带 `import_id`，此时 `lot.current_import_id` 还指向旧版本，
   读者完全看不到新数据。写库按 `CASTING_STAGE_CHUNK_ROWS` 分块，每块一个
   短事务，块与块之间释放 SQLite 写锁，所以大批归码期间其他批次照常发布。
2. **commit**：一个 `BEGIN IMMEDIATE` 事务里完成「补全/新增码 → 旧版本置
   `superseded` → 新版本置 `committed` → 切换 `lot.current_import_id`」。
   读者要么看到旧明细，要么看到新明细加配套码表，不会看到半成品。

失败路径（流损坏、缺列、换报并发冲突、写库异常）统一把该 `import_id` 置为
`failed`，删除其 staging 数据。因为码只在 commit 事务里分配，**失败批次用到的
缺陷名不会进入码表**，旧明细继续对外服务。

### 并发

- 每个批次号同一时间只允许一个 staging 入仓，第二个换报直接返回 `409`，
  版本号因此保持单调可信；
- 可选 `expected_import_id` 做乐观并发校验，发布方发现批次已被别人换过时
  返回 `409` 并保留对方的结果；
- 每块 staging 用 `BEGIN IMMEDIATE` 短事务串行化写入；WAL 模式下读不被写阻塞。

## 运行

```bash
docker compose up --build -d
curl -s localhost:8000/health          # ok
```

接口文档：<http://localhost:8000/docs>

## 试跑请求

生成样例流（宿主机需装 pyarrow）：

```bash
python scripts/make_demo_stream.py demo.arrow
```

或者直接在容器内生成，再拷到宿主机：

```bash
docker compose exec warehouse python /srv/scripts/make_demo_stream.py /tmp/demo.arrow
docker compose cp warehouse:/tmp/demo.arrow demo.arrow
```

入仓：

```bash
curl -s -X POST 'http://localhost:8000/lots/LOT-2024-001/imports' \
  -H 'content-type: application/vnd.apache.arrow.stream' \
  --data-binary @demo.arrow
```

```json
{"import_id":1,"lot_no":"LOT-2024-001","version":1,"status":"committed",
 "row_count":7,"null_defect_count":0,"distinct_name_count":4,"new_code_count":4}
```

按批取整数码明细：

```bash
curl -s 'http://localhost:8000/lots/LOT-2024-001/detail'
```

```json
{"lot_no":"LOT-2024-001","import_id":1,"total":7,"limit":1000,"offset":0,
 "rows":[
  {"row_no":0,"segment_no":0,"segment_row":0,"part_no":"P-1001","line_no":"L1","defect_code":1,"defect_name":"气孔"},
  {"row_no":1,"segment_no":0,"segment_row":1,"part_no":"P-1002","line_no":"L1","defect_code":2,"defect_name":"砂眼"},
  {"row_no":2,"segment_no":0,"segment_row":2,"part_no":"P-1003","line_no":"L2","defect_code":1,"defect_name":"气孔"},
  {"row_no":3,"segment_no":1,"segment_row":0,"part_no":"P-1004","line_no":"L2","defect_code":3,"defect_name":"缩松"},
  {"row_no":4,"segment_no":1,"segment_row":1,"part_no":"P-1005","line_no":"L3","defect_code":3,"defect_name":"缩松"},
  {"row_no":5,"segment_no":2,"segment_row":0,"part_no":"P-1006","line_no":"L3","defect_code":4,"defect_name":"夹渣"},
  {"row_no":6,"segment_no":2,"segment_row":1,"part_no":"P-1007","line_no":"L3","defect_code":1,"defect_name":"气孔"}]}
```

注意第 1、3 段下标都是 0，却分别是「气孔」和「缩松」。

取该批码表：

```bash
curl -s 'http://localhost:8000/lots/LOT-2024-001/codes'
# {"lot_no":"LOT-2024-001","import_id":1,"codes":[
#   {"code":1,"name":"气孔"},{"code":2,"name":"砂眼"},
#   {"code":3,"name":"缩松"},{"code":4,"name":"夹渣"}]}
```

一次取回「整数码明细 + 配套码表」（同一读快照，二者必然对得上）：

```bash
curl -s 'http://localhost:8000/lots/LOT-2024-001/pull'
```

按缺陷类别汇总各产线：

```bash
curl -s 'http://localhost:8000/lots/LOT-2024-001/summary'
```

带乐观并发校验的换报（批次已被别人换过则 409）：

```bash
curl -s -X POST 'http://localhost:8000/lots/LOT-2024-001/imports?expected_import_id=1' \
  -H 'content-type: application/vnd.apache.arrow.stream' \
  --data-binary @demo_v2.arrow
```

## 接口一览

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/lots/{lot_no}/imports` | 入仓/换报，body 为 Arrow IPC stream |
| GET | `/lots/{lot_no}` | 当前生效版本概要 |
| GET | `/lots/{lot_no}/detail` | 当前版本整数码明细，可按 `code` 过滤、分页 |
| GET | `/lots/{lot_no}/codes` | 当前版本使用的码表 |
| GET | `/lots/{lot_no}/pull` | 一次取明细 + 码表（同一快照） |
| GET | `/lots/{lot_no}/summary` | 按缺陷类别汇总，含各产线分布 |
| GET | `/lots/{lot_no}/imports` | 该批入仓历史（含 failed 及原因） |
| GET | `/imports/{import_id}` | 单次入仓状态 |
| GET | `/codes` | 全局只增码表，可按名字模糊查 |

HTTP 状态：`200` 成功；`400` 流不合法（缺列、类型不符、截断、无数据段、误传
IPC file）；`409` 换报并发冲突；`413` 超过 `CASTING_MAX_STREAM_BYTES`；`415`
content-type 不对；`503` 存储不可用。

## 输入流约定

- 必需列：工件号（`part_no` / `工件号` / `零件号`），缺陷名（`defect_name` /
  `缺陷名` / `缺陷名称` / `缺陷类别` / `缺陷`）；
- 可选列：产线（`line_no` / `产线` / `生产线`），缺失时明细里为 `null`；
- 缺陷名列可以是 `dictionary<string>`（推荐）或普通 `string`；
- 缺陷名或工件号为空的行保留，码为 `null`；
- 只接受 IPC **stream** 格式（`ipc.new_stream`），content-type 应为
  `application/vnd.apache.arrow.stream`（也接受 `application/octet-stream`）。

## 测试

```bash
pip install -r requirements-dev.txt
python -m pytest tests -q
```

- `tests/test_api.py`：段内字典解析、字典增量、同名同码、空值保持、换报替换、
  失败回滚、已发码不可改、IPC file 格式拒绝、零段流不覆盖旧数据、按码过滤、
  单快照取数等 19 项。
- `tests/test_summary.py`：按缺陷类别 × 产线汇总，含空缺陷名单列统计，2 项。
- `tests/test_concurrency.py`：拉起真实 uvicorn，自测大批归码期间其他批次照常
  发布、换报期间旧明细仍可读、换报中途失败不影响旧数据、同批次并发换报只有
  一个生效、多批并发引入同名新缺陷只发一个码，5 项。

合计 26 项，最近一次运行全部通过（约 12 秒）。

## 已知限制

- SQLite 单写者：所有入仓写入通过短事务串行化。吞吐足够单机产线场景，但
  不适合多实例共享同一库文件；需要横向扩展时应换 PostgreSQL。
- 单进程假设：`CASTING_RECOVER_STALE_STAGING=1` 在启动时把之前进程遗留的
  `staging` 记录判失败，因此不要用 `--workers > 1` 或多个容器共享同一库。
- 入仓是同步请求：超大流会长时间占用一个请求（但不会阻塞其他请求，见并发
  测试）；返回前不提供“进行中”的进度百分比，只能通过 `/imports/{id}` 的状态看
  `staging`/`committed`/`failed`。
- 明细按行存储，未做列存压缩；单批千万行级别需要评估库文件体积与分页性能。
