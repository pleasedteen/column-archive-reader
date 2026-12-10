# LCAR — 本地列式二进制归档读取服务

一个单 Node.js 进程、零运行时第三方依赖的本地服务，用于运维复查历史调用：从列式二进制
归档中找出**指定服务**里**耗时达到门限**的调用，并取回每行的**原始诊断字节**。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，`npm install` 只装编译期类型）
- 归档：三列（服务名 / 耗时毫秒 / 诊断字节），各列独立分页，页在文件中乱序排列
- 每页独立 CRC-32 校验；单页损坏只使该页覆盖的列段不可用，其它列与后续完好页照常使用
- 有界内存：224 MiB 的大诊断页按块流式校验；单条 ~192 MiB 的诊断值也只在
  “校验时定位、序列化时重读分块输出”，从不整体进内存，服务进程峰值 RSS < 160 MiB
- 一条命令完成“生成 → 完好轮查询 → 损坏轮查询 → 逐行逐字节核对 → RSS/时限断言”的对照回放

## 快速开始

```bash
npm install          # 仅安装 typescript / @types/node（编译期）
npm run build        # tsc 编译到 dist/
npm test             # 小归档上的功能/损坏/边界/零字节/序列化自测（58 个断言）

# 一条命令的对照回放（默认 6.6 万行、224 MiB 诊断大页、其中单行 ~192 MiB、
# 门限 1300ms、服务 billing；两轮各起一个全新 HTTP 服务进程）
npm run replay -- --data-dir ./lcar-data
```

回放对完好轮与损坏轮各启动一个全新 HTTP 服务进程执行同一查询，把响应体（完好轮约
268 MiB JSON）落盘后**流式**解析：每个返回行的诊断字节与确定性生成模型逐字节核对，
再按原始行号对照两轮结果，打印各自峰值 RSS 与总耗时；任一轮服务进程峰值 RSS 超过
160 MiB 或总时长超过 80 s 时以非零码退出。

单独使用各组件：

```bash
# 归档生成器（行数、大页 MiB 可选）
node dist/generator.js ./lcar-data/a.lcar [rows=66000] [bigPageMiB=224]

# 一次性查询（独立短生命周期进程，JSON 流式写到 stdout，stderr 打印 peakRssKiB）
node dist/query-cli.js --archive ./lcar-data/a.lcar --service billing --min-duration-ms 1300

# 制造一份损坏副本（可信目录不动；翻转大诊断页中另一行值的末字节 + 一个服务页）
node dist/corrupt.js ./lcar-data/a.lcar ./lcar-data/a-corrupt.lcar

# 常驻 HTTP 服务（--port 0 表示由内核分配端口，启动行打印实际端口；
# 退出前在 stderr 打印 peakRssKiB）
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
- `GET /query?service=<名称>&minDurationMs=<整数>` → 与一次性查询相同结构的 JSON。
  响应为**流式输出**（chunked）：诊断值的 base64 按块编码随生成随发送，单行 ~192 MiB
  的诊断（约 256 MiB base64）也不会在服务进程内整体驻留。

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

- 只整读 64 字节文件头与很小的目录；数据页一律按 256 KiB 块流式处理。
- 诊断列分两个阶段：**查询时**对每个诊断页做整页校验（偏移表边界/单调性检查 +
  全载荷增量 CRC-32），只为本次返回的行记录 `(offset, length)` 定位，不保留任何
  诊断字节；**序列化时**再按定位从磁盘分块重读，base64 以 3 字节对齐的块边编码边
  写进响应流。整页 CRC 先于任何一行输出完成校验，因此哪怕损坏的是同页另一行的
  末字节，该页所有返回行也一律 `readable=false`。
- blob 偏移表整读（6 万行约 240 KiB）并做边界/单调性校验；服务名/耗时页本身很小，
  整页读取仍远低于预算。
- 对照回放的每一轮都在**全新的 HTTP 服务进程**中进行：峰值 RSS 同时取进程自身退出前
  报告的 `/proc/self/status: VmHWM` 与父进程轮询的 `VmRSS` 两路度量的较大值；
  响应体落盘后由回放进程流式逐字节核对，回放自身同样不驻留大值。

## 目录结构

```
src/
  format.ts     LCAR v1 二进制布局、编解码与校验常量
  crc.ts        增量 CRC-32（zlib.crc32 封装）
  reader.ts     有界内存读取器：页校验 + 诊断定位 + hit/review/skip 查询语义
  serialize.ts  流式 JSON 序列化器（CLI 与 HTTP 服务共用，base64 分块输出）
  generator.ts  确定性归档生成器（乱序页、独立分页、224 MiB 大页、单行 ~192 MiB）
  corrupt.ts    损坏副本构造（目录不动，翻转同页另一行值的末字节）
  query-cli.ts  一次性查询进程（JSON 到 stdout，峰值 RSS 到 stderr）
  server.ts     常驻 HTTP 服务（流式响应，退出前报告峰值 RSS）
  replay.ts     一条命令的对照回放与断言
  selftest.ts   小归档正确性/损坏/边界/零字节/序列化自测
```
