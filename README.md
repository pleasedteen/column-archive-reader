# LCAR — 本地列式二进制归档读取服务

一个单 Node.js 进程、零运行时第三方依赖的本地服务，用于运维复查历史调用：从列式二进制
归档中找出**指定服务**里**耗时达到门限**的调用，并取回每行的**原始诊断字节**。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，`npm install` 只装编译期类型）
- 归档：三列（服务名 / 耗时毫秒 / 诊断字节），各列独立分页，页在文件中乱序排列
- 每页独立 CRC-32 校验；单页损坏只使该页覆盖的列段不可用，其它列与后续完好页照常使用
- 有界内存：224 MiB 的大诊断页按 1 MiB 块流式读取并增量校验，单查询进程峰值 RSS < 80 MiB
- 一条命令完成“生成 → 完好轮查询 → 损坏轮查询 → 逐行核对 → RSS/时限断言”的对照回放
- **无损压实**：`compact` 把“约 6 万条诊断共用四种前缀、每条仅末尾 256 字节各异”的 224 MiB 诊断页
  改写为 LCAR codec 4（前缀字典 + 256 字节尾区），整档 228 MiB → **19.4 MiB（≤ 32 MiB）**；
  压实后的单文件仍由**同一个 `query-cli` / HTTP 查询**直接读取，答案与原档逐字节一致；
  压实页尾被截短且页 CRC 已修复时，读取器的语义完整性校验仍会把原页整段判为不可读，其它页照常返回

## 快速开始

```bash
npm install          # 仅安装 typescript / @types/node（编译期）
npm run build        # tsc 编译到 dist/
npm test             # 小归档上的功能/损坏/边界/零字节自测（20 个断言）

# 一条命令的对照回放（默认 6.6 万行、224 MiB 诊断大页、门限 1300ms、服务 billing）
npm run replay -- --data-dir ./lcar-data
```

回放输出两轮的逐行核对表（按原始行号、每行一次）、各自峰值 RSS 与总耗时，并在任一轮
峰值 RSS 超过 160 MiB 或总时长超过 80 s 时以非零码退出。

单独使用各组件：

```bash
# 归档生成器（行数、大页 MiB 可选）
node dist/generator.js ./lcar-data/a.lcar [rows=66000] [bigPageMiB=224]

# 一次性查询（独立短生命周期进程，stderr 打印 peakRssKiB）
node dist/query-cli.js --archive ./lcar-data/a.lcar --service billing --min-duration-ms 1300

# 制造一份损坏副本（可信目录不动，翻转一个服务页 + 大诊断页的值区字节）
node dist/corrupt.js ./lcar-data/a.lcar ./lcar-data/a-corrupt.lcar

# 常驻 HTTP 服务
node dist/server.js --archive ./lcar-data/a.lcar --port 8080
curl "http://127.0.0.1:8080/query?service=billing&minDurationMs=1300"
```

## 无损压实（存量 LCAR → 单文件 compact）

针对“6.6 万行、一张 224 MiB 诊断页、约 6 万条诊断共用四种前缀、每条只有末尾 256 字节各异、
其余页合计 ≤ 5 MiB”的存量归档，提供离线压实器；压实产物是**单个标准 LCAR 文件**，
`query-cli.js`、`server.js` 与查询 JSON 契约均无需更换调用方式即可直接读取。

```bash
npm run build

# 1) （可选）生成与任务同形的结构化夹具：四前缀 + 每条 256B 唯一尾，66000 行 / 224 MiB 大页
node dist/structgen.js ./lcar-compact/structured.lcar 66000 224 4 256

# 2) 压实任意存量 LCAR（位置参数；也支持 --input/--output 与 --tail-window）
npm run compact -- ./lcar-compact/structured.lcar ./lcar-compact/compact.lcar
#   实测：228.24 MiB -> 19.40 MiB（大诊断载荷 224.19 MiB -> 15.35 MiB，4 个前缀组），≤ 32 MiB

# 3) 用现有查询直接读压实文件（与读原档完全相同的命令）
node dist/query-cli.js --archive ./lcar-compact/compact.lcar \
  --service billing --min-duration-ms 1300

# 4) 构造“压实页尾截短、但帧 CRC 与目录已修复”的损坏副本
node dist/compact-corrupt.js ./lcar-compact/compact.lcar \
  ./lcar-compact/compact-tail-trunc.lcar 4096

# 5) 一键完整对照（生成夹具 -> 压实 -> 原档/压实完好/截短损坏三个全新查询进程 ->
#    逐行比对 -> 32 MiB 与两轮 160 MiB RSS 断言）
npm run compact-replay -- --data-dir ./lcar-compact

# 压实器/编码/截短语义的快速自测（377 个断言）
npm run compact-test

# 或者一条命令跑全部构建 + 两套自测 + 全量压实对照
npm run verify
```

`compact` 对每个诊断 BLOB 页自动做前缀/尾分解（默认尾窗 256 字节，`--tail-window` 可调）：
行 `D_i = P[g_i] + T_i`，相同前导字节的行共享字典中的一份 `P[g]`，每行只保存
`(prefixId, origLen)` 与自己的尾 `T_i`（按偏移表拼接）。若某页压缩后反而更大
（例如 `generator.ts` 产出的高熵随机诊断），该页**原样透传**为 codec 1，因此压实器对任意
LCAR 归档都是无损且不会膨胀的；源页 CRC/目录任一不符都会拒绝压实。压实器在写出前还会对
每个打包页做全量逐行还原自检。

### 压实编码 LCAR codec 4（CODEC_PACKED_DIAG，仅列 2）

帧仍是 28 字节帧头 + 载荷，帧 CRC 仍只覆盖载荷，目录条目沿用 48 字节结构（`codec=4`）。
载荷布局（小端）：

```
u32 magic 'LPCK' (0x4B43504C)      u32 version = 1
u32 n 行数                          u32 groupCount 前缀组数
u32 tailWindow                      u64 origTotalBytes（原始诊断字节总和）
u32 metaTableBytes (= n*8)
字典 groupCount 项：u32 prefixLen + prefix 字节
元数据表 n*8：每行 u32 prefixId + u32 origLen
尾偏移表 u32[n+1]：offsets[i] 为第 i 行尾在尾区起点内的偏移，offsets[n]=尾区总长
尾区：T_0 || T_1 || ... || T_{n-1}
```

读取器（`reader.ts`）在 CRC 之后额外执行**整页语义完整性校验**：魔数/版本/表界、偏移单调、
每行 `offsets[i+1]-offsets[i] === origLen - 字典前缀长`、偏移表末端必须等于物理尾区长度。
因此当压实页尾被截短、而截断后的载荷被重新计算 CRC（帧头与目录也一致）时，CRC 校验虽通过，
语义校验仍会抛错，查询把目录中该页对应的**整段列值**（本例 columnId=2, firstRow=1,
rowCount=60000）登记为 `poisonedPages` 并令其中返回行 `diag.readable=false`（不带 data 字段）；
同一查询里的行 0 零字节锚点页、尾部诊断页以及 service/duration 页照常返回且字节精确。
这与既有“单页损坏只隔离该列段”的语义完全一致。

实测（本仓库环境，Node v22）：完好轮与损坏轮各返回 63 行（数十行），查询进程峰值 RSS
分别约 88.4 / 88.5 MiB（`VmHWM` 与父进程 20 ms 轮询 `VmRSS` 取大），远低于 160 MiB；
压实完好轮与原档查询的 JSON 行结果（含 base64 诊断）逐行一致。

## 查询语义（命中 / 待核对 / 跳过）

对每一行，依据三列各自可读与否判定：

- **命中 hit**：能确定服务名相符 **且** 耗时 ≥ 门限。
- **跳过 skip**：只要能确定任一条件不满足（确定是别的服务，或确定耗时低于门限）。
- **待核对 review**：无法证明不符、又无法证明完全满足（某列所在页损坏导致不可判定）。

返回行（hit 与 review）都带诊断内容：

- 可读：`diag.readable=true` 且 `diag.dataBase64` 为原始字节的 base64；
  **零字节内容是 `""`（空字符串），仍然可读**。
- 不可读：`diag.readable=false`，不带 data 字段——与零字节明确区分。

页内出现以下任一情况，该页覆盖的**整段列值**均判为不可用，但同一次查询继续使用其它列
和后续完好页：值截断、blob 偏移表与目录页界不符、偏移非单调/越界、CRC-32 校验失败。
最终结果按原始行号排序，每行只出现一次。

## 归档格式 LCAR v1（公开规范）

所有多字节整数均为小端。文件布局：

```
+----------------------------+ 偏移 0
| 文件头 64 字节              |
+----------------------------+ HEADER_SIZE(64)
| 数据页（顺序与行号无关）     |
| ...                        |
+----------------------------+
| 目录页（可信，位于文件末尾） |
+----------------------------+ EOF
```

### 文件头（64 字节）

| 偏移 | 类型 | 含义 |
| --- | --- | --- |
| 0  | u32 | 文件头魔数 `LCAR`（小端数值 0x5241434C） |
| 4  | u32 | 格式版本 = 1 |
| 8  | u64 | 总行数 totalRows |
| 16 | u64 | 数据区起始（=64） |
| 24 | u64 | 目录页偏移 |
| 32 | u64 | 目录页长度 |
| 40 | u32 | 目录体 CRC-32 |
| 44..63 | 保留，填 0 |

### 数据页帧（28 字节帧头 + 载荷）

| 偏移 | 类型 | 含义 |
| --- | --- | --- |
| 0  | u32 | 帧魔数 `LCAP` |
| 4  | u32 | 列 id：0=service，1=durationMs，2=diag |
| 8  | u32 | 编码：1=BLOB_TABLE，2=INT64_TABLE，4=PACKED_DIAG（前缀/尾压实，见下文“无损压实”）；目录帧为 3=CATALOG |
| 12 | u32 | firstRow（覆盖行段起始行号） |
| 16 | u32 | rowCount |
| 20 | u32 | payloadLen（其后载荷字节数） |
| 24 | u32 | 载荷 CRC-32（仅覆盖载荷，不含帧头） |

- **BLOB_TABLE 载荷**（service、diag）：`u32[n+1] offsets` 后接 `bytes values`。
  `offsets[i]` 是第 i 行在 values 内的起始偏移，`offsets[n]` 为 values 总长度；
  第 i 行字节为 `values[offsets[i]..offsets[i+1])`，允许零长度，内容为任意字节。
- **INT64_TABLE 载荷**（durationMs）：`s64[n]`，小端。

### 目录页（可信）

帧编码为 CATALOG；载荷前 4 字节为条目数，随后每条目 48 字节：

| 偏移 | 类型 | 含义 |
| --- | --- | --- |
| 0  | u64 | 页帧绝对偏移 pageOffset |
| 8  | u64 | 整帧长度 pageLength（含帧头） |
| 16 | u32 | 列 id |
| 20 | u32 | 编码 |
| 24 | u32 | firstRow |
| 28 | u32 | rowCount |
| 32 | u32 | 该页载荷 CRC-32 |
| 36 | u32 | 保留=0 |

目录给出每页的实际字节范围、所属列与覆盖行段；读取器先校验目录自身 CRC，再逐条核对
帧头与目录的列/编码/行段/页界一致性，任一不符即把该页标记为故障页（该列段不可用）。

### 校验

CRC-32 采用 ISO 3309 / ITU-T V.42 多项式（与 zlib/gzip 相同），通过 Node 22 的
`zlib.crc32(chunk, prev)` 增量计算，因此大页无需整体进内存即可逐块校验。

## HTTP 接口

- `GET /health` → `{"ok":true}`
- `GET /query?service=<名称>&minDurationMs=<整数>` → 与一次性查询相同结构的 JSON：

```json
{
  "service": "billing",
  "minDurationMs": 1300,
  "totalRows": 66000,
  "skippedRows": 65937,
  "rows": [
    { "row": 0, "class": "hit", "serviceName": "billing", "durationMs": 1300,
      "diag": { "readable": true, "dataBase64": "" } }
  ],
  "poisonedPages": [
    { "columnId": 2, "firstRow": 1, "rowCount": 60000, "reason": "page CRC-32 mismatch" }
  ]
}
```

## 内存与时序设计要点

- 只整读 64 字节文件头与很小的目录；数据页一律按块流式处理。
- blob 页先读偏移表做边界/单调性校验，再按“本次查询实际需要的行”稀疏提取，
  其余窗口仅参与 CRC 不累加内容；诊断字节只为最终返回的行保留。
- 复用单个 1 MiB 块缓冲；服务名/耗时页本身很小，整页读取仍远低于预算。
- 对照回放的每个查询都在**全新的短生命周期 Node 进程**中运行，峰值 RSS 同时用进程
  自身读取的 `/proc/self/status: VmHWM` 与父进程轮询的 `VmRSS` 两路度量取较大值。

## 目录结构

```
src/
  format.ts          LCAR v1 二进制布局、编解码与校验常量（含 codec 4）
  crc.ts             增量 CRC-32（zlib.crc32 封装）
  packed.ts           codec 4 前缀/尾压实编码、严格语义校验与逐行还原
  reader.ts          有界内存读取器与 hit/review/skip 查询语义（同时读 codec 1/2/4）
  generator.ts       确定性归档生成器（乱序页、独立分页、224 MiB 流式大页）
  structgen.ts       同形结构化夹具（四种共享前缀 + 每条 256B 唯一尾）
  compact.ts         存量 LCAR 无损压实 CLI/库（可压缩页走 codec 4，其余原样透传）
  compact-corrupt.ts 压实页尾截短 + CRC/目录修复的损坏副本构造
  compact-replay.ts  压实全链路对照回放（32 MiB、逐行一致、截短语义、160 MiB RSS）
  compact-selftest.ts 压实/编码/截断/透传/二次压实快速自测
  query-run.ts       全新进程跑 query-cli 并双路度量峰值 RSS
  corrupt.ts         损坏副本构造（目录不动，定向翻转值区字节）
  query-cli.ts       一次性查询进程（JSON 到 stdout，峰值 RSS 到 stderr）
  server.ts          常驻 HTTP 服务
  replay.ts          原始生成器一条命令的对照回放与断言
  selftest.ts        小归档正确性/损坏/边界/零字节自测
```
