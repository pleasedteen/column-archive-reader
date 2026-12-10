# LCAR — 本地列式二进制归档读取服务

一个单 Node.js 进程、零运行时第三方依赖的本地服务，用于运维复查历史调用：从列式二进制
归档中找出**指定服务**里**耗时达到门限**的调用，并取回每行的**原始诊断字节**。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，`npm install` 只装编译期类型）
- 归档：三列（服务名 / 耗时毫秒 / 诊断字节），各列独立分页，页在文件中乱序排列
- 每页独立 CRC-32 校验；单页损坏只使该页覆盖的列段不可用，其它列与后续完好页照常使用
- 目录是唯一可信元数据：帧头的列/编码/行段/页界之外，帧头 CRC 还必须与目录条目记录的
  `pageCrc32` 一致；“等长旧页”即使自带合法帧 CRC（页自身校验通过），只要与目录 CRC 不符，
  整段即判故障，该页所有返回行的诊断一律 `readable=false`
- 有界内存：224 MiB 的大诊断页按 1 MiB 块流式读取并增量校验；当一个命中行独占约
  224 MiB 诊断时，JSON 响应按 12 KiB 对齐片增量 base64 直写 HTTP/stdout（先整页 CRC
  预检再流式输出，故障页不会吐出半截 JSON），两轮服务进程峰值 RSS 实测约 92/80 MiB，
  均低于 160 MiB 预算
- 一条命令完成“生成 6.6 万行/224 MiB 单命中大页场景 → 构造等长旧页替换副本 →
  两轮真实 HTTP 服务对照 → 逐行 SHA-256 核对 → RSS/时限断言”的对照回放

## 快速开始

```bash
npm install          # 仅安装 typescript / @types/node（编译期）
npm run build        # tsc 编译到 dist/
npm test             # 小归档上的功能/损坏/边界/零字节/等长旧页替换/流式 JSON 自测（41 个断言）

# 一条命令的对照回放（默认 6.6 万行、224 MiB 诊断大页几乎全属于同一个 billing≥1300 命中行）
npm run replay -- --data-dir ./lcar-data
```

回放依次构造 `scenario.lcar`（6.6 万行、数十个 billing≥1300 命中，224 MiB 诊断页中
约 220 MiB 属于第 1 行这一个命中行）与 `scenario-replaced.lcar`（把大诊断帧整体替换为
等长、自带合法 CRC 的旧页，目录不动），随后各启动一个全新的 `dist/server.js` 进程，经
`GET /query` 把 JSON 响应流式落盘；完好轮由 `response-check` 对每个命中行做解码 +
SHA-256 逐行核对（含 220 MiB 大行的完整原文），替换轮断言该页 60 个返回行全部
`diag.readable=false`、第 0 行零字节仍可读、尾部完好页内容逐字节一致、分类不变。
回放输出两轮的逐行核对表（按原始行号、每行一次）、各自峰值 RSS（20 ms 轮询 VmRSS、
查询后读取 VmHWM、服务退出时自报 VmHWM 三路取最大）与总耗时，并在任一轮峰值 RSS
超过 160 MiB 或总时长超过 80 s 时以非零码退出（本机实测约 10–18 s、峰值约 92/80 MiB）。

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
和后续完好页：值截断、blob 偏移表与目录页界不符、偏移非单调/越界、CRC-32 校验失败、
帧头 CRC 与目录记录的 `pageCrc32` 不一致（含“等长旧页”整体替换：旧帧自身 CRC 合法，
但与可信目录不符）。最终结果按原始行号排序，每行只出现一次。

注意校验信任链：目录页先通过自身 CRC；目录条目的 `pageCrc32` 是数据页载荷 CRC 的
**权威期望值**。读取器在目录核对阶段比较帧头 CRC 字段与目录 CRC，并在流式校验时把
实际载荷 CRC 与目录 CRC 比较——因此把整帧换成“页自身校验通过”的等长旧页也会被识别，
不会把旧诊断当作原文返回。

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
帧头与目录的列/编码/行段/页界/**帧 CRC 与目录 `pageCrc32`** 一致性，任一不符即把该页
标记为故障页（该列段不可用）。运行期载荷 CRC 也一律以目录 `pageCrc32` 为准。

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
- JSON 输出走 `ArchiveReader.queryJsonStream`：标量行前缀先写出，诊断 base64 由
  `RollingBase64` 按 12 KiB 输入对齐分片增量编码，经带背压的 sink 直接写
  stdout/HTTP 响应；单个 224 MiB 大行不会形成 224 MiB Buffer + 300 MiB base64 字符串
  + 整份 JSON 字符串的叠加。超大分组先做一次整页 CRC 预检，通过后才流式输出，
  保证故障页对应的行在 JSON 中全部是 `readable:false` 而不会出现半截响应。
- 对照回放的每个查询都在**全新的短生命周期 Node 进程**（回放中是常驻 HTTP 服务进程，
  两轮各起一个）中运行，峰值 RSS 同时用进程自身读取的 `/proc/self/status: VmHWM`、
  父进程轮询的 `VmRSS` 与服务退出时自报的 `peakRssKiB` 三路度量取较大值。

## 目录结构

```
src/
  format.ts         LCAR v1 二进制布局、编解码与校验常量
  crc.ts            增量 CRC-32（zlib.crc32 封装）
  reader.ts         有界内存读取器、hit/review/skip 查询语义与流式 JSON 输出
  generator.ts      确定性归档生成器（乱序页、独立分页、224 MiB 流式大页）
  corrupt.ts        损坏副本构造（目录不动，定向翻转值区字节）
  scenario.ts       回放场景：6.6 万行 + 单命中行独占 224 MiB 大页 + 等长旧页替换
  response-check.ts 回放用响应核对器（解析 JSON、解码诊断、逐行 SHA-256 比对）
  query-cli.ts      一次性查询进程（流式 JSON 到 stdout，峰值 RSS 到 stderr）
  server.ts         常驻 HTTP 服务（流式 /query，退出时在 stderr 报 VmHWM）
  replay.ts         一条命令的两轮 HTTP 对照回放与 RSS/时限断言
  selftest.ts       小归档正确性/损坏/边界/零字节/旧页替换/流式 JSON 自测
```
