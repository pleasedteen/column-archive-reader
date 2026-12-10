# LCAR — 本地列式二进制归档读取服务

一个单 Node.js 进程、零运行时第三方依赖的本地服务，用于运维复查历史调用：从列式二进制
归档中找出**指定服务**里**耗时达到门限**的调用，并取回每行的**原始诊断字节**。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，`npm install` 只装编译期类型）
- 归档：三列（服务名 / 耗时毫秒 / 诊断字节），各列独立分页，页在文件中乱序排列
- 每页独立 CRC-32 校验；单页损坏只使该页覆盖的列段不可用，其它列与后续完好页照常使用
- **可信目录优先**：帧自身再自洽，只要载荷 CRC-32 与目录钉住的 `pageCrc32` 不符（例如复查时
  混入的另一份归档的同位置服务页），该页覆盖的整段服务名一律判为不可读
- 有界内存：224 MiB 的大诊断由**单行**独占，按 1 MiB 块流式读取、增量校验，并以 16 KiB
  base64 写块背压投递；常驻服务进程峰值 RSS 远低于 160 MiB
- 一条命令完成“生成 → 完好轮 HTTP 查询 → 外来页错配轮 HTTP 查询 → 逐行流式核对 → RSS/时限断言”的对照回放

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

# 制造一份混入外来服务页的副本（可信目录不动；该页帧头/CRC 自洽，但与目录钉住的 CRC 不符）
node dist/corrupt.js ./lcar-data/a.lcar ./lcar-data/a-foreign.lcar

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
此外，**帧头携带的载荷 CRC-32 与可信目录条目的 `pageCrc32` 不一致时，即使该帧自身的所有
内部校验都通过，也整页判故障**——这正是混入的另一份归档同位置页的特征。最终结果按原始
行号排序，每行只出现一次。

### 外来服务页与 224 MiB 单行诊断

生成器把整个 224 MiB 诊断预算放到单独一行（`GIANT_ROW`，位于第二个服务页内），该行属于
与查询目标不同的服务、耗时达到门限。因此：

- 完好轮：该行在服务名过滤阶段即被**跳过**，224 MiB 完全不读取；
- 错配轮：其服务页被同位置的外来页替换后，服务名整段不可读，无法再证明它是别的服务；
  耗时仍达到门限，于是该行转为 **review**，必须把完整 224 MiB 诊断按原行序流式返回。
  同页中能确定耗时低于门限的行依旧跳过，后续完好诊断页的结果照常交付。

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
    { "columnId": 0, "firstRow": 5000, "rowCount": 5000,
      "reason": "frame payload CRC-32 does not match the trusted catalog entry" }
  ]
}
```

响应是流式的：诊断字节在 1 MiB 读取窗内编码成 base64，并以 16 KiB 小块经背压写入，
单个 224 MiB 值从不同时以原始字节和 base64 文本两种形态驻留内存。

## 内存与时序设计要点

- 只整读 64 字节文件头与很小的目录；数据页一律按块流式处理。
- blob 页先读偏移表做边界/单调性校验，再按“本次查询实际需要的行”稀疏提取，
  其余窗口仅参与 CRC 不累加内容；诊断字节只为最终返回的行保留。
- 复用单个 1 MiB 块缓冲；服务名/耗时页本身很小，整页读取仍远低于预算。
- 诊断页先整页流式校验（不保留字节），通过后再按行前向稀疏重读并即时 base64 输出；
  base64 编码器逐值复位，跨行吗串字节，且每个写块在交给 sink 前复制，避免缓冲别名。
- 写块控制在 16 KiB，限制慢速 HTTP 客户端背压时在内核/socket 层积压的在途字节。
- 对照回放的每一轮都在**全新的短生命周期 HTTP 服务进程**中运行，峰值 RSS 同时用进程
  自身退出时读取的 `/proc/self/status: VmHWM` 与父进程轮询的 `VmRSS` 两路度量取较大值；
  父进程侧的响应核对器按字节增量扫描并增量解码 base64，自身也不缓存 224 MiB 响应。

## 目录结构

```
src/
  format.ts     LCAR v1 二进制布局、编解码与校验常量
  crc.ts        增量 CRC-32（zlib.crc32 封装）
  reader.ts     有界内存读取器与 hit/review/skip 查询语义
  generator.ts  确定性归档生成器（乱序页、独立分页、224 MiB 单行流式大诊断）
  corrupt.ts    外来服务页混入（目录不动，同位置页自洽但与目录 CRC 不符）
  query-cli.ts  一次性流式查询进程（JSON 到 stdout，峰值 RSS 到 stderr）
  server.ts     常驻 HTTP 服务（流式背压响应，退出时报告峰值 RSS）
  replay.ts     一条命令的双进程 HTTP 对照回放、增量逐行核对与断言
  selftest.ts   小归档正确性/损坏/边界/零字节/外来页/流式一致性自测
```
