# LCAR — 本地列式二进制归档读取服务

一个单 Node.js 进程、零运行时第三方依赖的本地服务，用于运维复查历史调用：从列式二进制
归档中找出**指定服务**里**耗时达到门限**的调用，并取回每行的**原始诊断字节**。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，`npm install` 只装编译期类型）
- 归档：三列（服务名 / 耗时毫秒 / 诊断字节），各列独立分页，页在文件中乱序排列
- 每页独立 CRC-32 校验；单页损坏只使该页覆盖的列段不可用，其它列与后续完好页照常使用
- 有界内存：224 MiB 的大诊断页（内含一条 200 MiB 的单条诊断，本身已超过 160 MiB 的进程
  内存预算）按 1 MiB 块流式读取、增量校验；大值只保留磁盘定位符，响应时分块 base64 直写
  套接字，慢客户端只产生背压、不会让服务缓存整条值，单查询进程峰值 RSS < 160 MiB
- 一条命令完成“生成 → 完好轮 HTTP 查询 → 尾损坏轮 HTTP 查询 → 流式逐行核对 → RSS/时限断言”
  的对照回放；每轮都是全新短生命周期服务进程，慢客户端读完全部原始字节

## 快速开始

```bash
npm install          # 仅安装 typescript / @types/node（编译期）
npm run build        # tsc 编译到 dist/
npm test             # 小归档上的功能/损坏/边界/零字节自测（20 个断言）

# 一条命令的对照回放（默认 6.6 万行、224 MiB 诊断大页、门限 1300ms、服务 billing）
npm run replay -- --data-dir ./lcar-data
```

回放输出两轮的逐行核对表（按原始行号、每行一次）、各自峰值 RSS 与总耗时，并在任一轮
峰值 RSS 超过 160 MiB 或总时长超过 80 s 时以非零码退出。两轮查询都走真实 HTTP：每轮启动
一个全新的服务进程，客户端故意慢速读取（周期性暂停套接字）以施加背压，响应边收边做
base64 增量解码与 SHA-256 核对，200 MiB 的值全程不进任何一方的内存。

单独使用各组件：

```bash
# 归档生成器（行数、大页 MiB 可选）
node dist/generator.js ./lcar-data/a.lcar [rows=66000] [bigPageMiB=224]

# 一次性查询（独立短生命周期进程，stderr 打印 peakRssKiB）
node dist/query-cli.js --archive ./lcar-data/a.lcar --service billing --min-duration-ms 1300

# 制造一份损坏副本（可信目录不动，翻转一个服务页 + 大诊断页载荷的最后一个字节）
node dist/corrupt.js ./lcar-data/a.lcar ./lcar-data/a-corrupt.lcar

# 常驻 HTTP 服务
node dist/server.js --archive ./lcar-data/a.lcar --port 8080
curl "http://127.0.0.1:8080/query?service=billing&minDurationMs=1300"
```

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
| 8  | u32 | 编码：1=BLOB_TABLE，2=INT64_TABLE（目录帧为 3=CATALOG） |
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
- blob 页分两阶段：**阶段一**先读偏移表做边界/单调性校验，再用可复用的 1 MiB 缓冲流式
  跑完整页 CRC-32，期间不复制任何值字节；只有整页校验通过后，**阶段二**才解析本次查询
  需要的行。因此页尾损坏会在校验阶段直接判定整页不可读，绝不会先把 200 MiB 值缓冲进来。
- 小值（≤ 256 KiB）整读后随结果保留；超过阈值的大值不进内存，只记录
  `DiagLocator { fileOffset, length }`。序列化时由读取器按 1 MiB 块重新从磁盘读取、带
  0..2 字节进位地分块 base64，直接写到 HTTP 套接字或 stdout，并 `await` 每次写入的
  drain——客户端读得慢时生产者随之停住，在途数据始终只有一个块。
- 复用单个 1 MiB 块缓冲；服务名/耗时页本身很小，整页读取仍远低于预算。
- 对照回放的每个服务都在**全新的短生命周期 Node 进程**中运行，峰值 RSS 同时用进程存活期
  读取的 `/proc/<pid>/status: VmHWM` 与父进程轮询的 `VmRSS` 两路度量取较大值。
- 诊断内容由生成器确定性填充，回放端无需 224 MiB 副本即可用同一填充函数重算每行期望长度
  与 SHA-256，对完好轮（含 200 MiB 巨值）做逐行字节级核对。

## 目录结构

```
src/
  format.ts     LCAR v1 二进制布局、编解码与校验常量
  crc.ts        增量 CRC-32（zlib.crc32 封装）
  reader.ts     有界内存读取器与 hit/review/skip 查询语义
  generator.ts  确定性归档生成器（乱序页、独立分页、224 MiB 流式大页）
  corrupt.ts    损坏副本构造（目录不动，定向翻转值区字节）
  query-cli.ts  一次性查询进程（JSON 流式到 stdout，峰值 RSS 到 stderr）
  server.ts     常驻 HTTP 服务（背压流式响应，慢客户端不缓存）
  serialize.ts  分块 JSON / base64 流式序列化（CLI 与 HTTP 共用）
  replay.ts     一条命令的 HTTP 两轮对照回放与断言
  selftest.ts   小归档正确性/损坏/边界/零字节/定位符自测
```
