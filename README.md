# LCAR — 本地列式二进制归档读取服务

一个单 Node.js 进程、零运行时第三方依赖的本地服务，用于运维复查历史调用：从列式二进制
归档中找出**指定服务**里**耗时达到门限**的调用，并取回每行的**原始诊断字节**。

诊断列中的一行可以是一个**普通单卷、不压缩（ZIP method=0）、不加密的 ZIP 诊断包**，
包里有多个按名取用的附件。服务在沿用同一套筛选与行序的前提下，提供按附件名的逐行状态
查询（存在 / 为空 / 缺失 / 不可读）与有界内存的原始成员字节流（192 MiB 附件也不整包入内存）。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，`npm install` 只装编译期类型）
- 归档：三列（服务名 / 耗时毫秒 / 诊断字节），各列独立分页，页在文件中乱序排列
- 每页独立 CRC-32 校验；单页损坏只使该页覆盖的列段不可用，其它列与后续完好页照常使用
- ZIP 级隔离：某个 ZIP 截断或某个成员 CRC 损坏只影响该行的该附件；LCAR 诊断页损坏时
  整页不交付任何附件字节，后续完好行照常返回
- 有界内存：224 MiB 的大诊断页按 1 MiB 块流式读取并增量校验；192 MiB 附件经 HTTP
  直接从文件分块流出并先做 CRC 校验，单个常驻 Node 服务从启动到退出峰值 RSS < 160 MiB
- 一条命令完成“生成 → 完好页轮（CLI + HTTP + 192 MiB 下载核对）→ 坏页轮 → 逐行核对
  → RSS/时限断言”的对照回放（默认 6.6 万行、224 MiB 诊断大页、80 s 内）

## 快速开始

```bash
npm install          # 仅安装 typescript / @types/node（编译期）
npm run build        # tsc 编译到 dist/
npm test             # 小归档上的功能/损坏/边界/零字节/ZIP 附件自测（42 个断言）

# 一条命令的对照回放（默认 6.6 万行、224 MiB 诊断大页、门限 1300ms、服务 billing；
# 其中行 101 的 trace.bin 为恰好 192 MiB 的附件，另含空/缺失/截断/成员损坏四个夹具行）
npm run replay -- --data-dir ./lcar-data
```

`npm test` 与 `npm run replay` 自身也会先执行 `tsc`，因此只 `npm install` 后直接运行
`npm run replay` 同样可用。回放输出两轮的逐行附件核对表（按原始行号、每行一次）、
各 CLI 进程与两个 HTTP 服务实例各自的峰值 RSS、192 MiB 下载的 SHA-256 核对与总耗时，
并在任一峰值 RSS 超过 160 MiB 或总时长超过 80 s 时以非零码退出。

单独使用各组件：

```bash
# 归档生成器（行数、大页 MiB 可选；默认即 6.6 万行 + 224 MiB 页 + 192 MiB 附件场景）
node dist/generator.js ./lcar-data/a.lcar [rows=66000] [bigPageMiB=224]
# 生成器同时写出 ./a.lcar.source.json：场景夹具行、192 MiB 成员的 CRC32/SHA-256 等

# 一次性查询（独立短生命周期进程，stderr 打印 peakRssKiB）
node dist/query-cli.js --archive ./lcar-data/a.lcar --service billing --min-duration-ms 1300

# 按附件名的逐行状态查询（同样的筛选与行序；stdout 为 JSON，stderr 为 peakRssKiB）
node dist/attachment-cli.js --archive ./lcar-data/a.lcar --service billing \
  --min-duration-ms 1300 --name trace.bin

# 取回某一行的具名附件原始字节（先做 ZIP 成员 CRC 校验，再分块落盘/ stdout）
node dist/attachment-cli.js --archive ./lcar-data/a.lcar --service billing \
  --min-duration-ms 1300 --name trace.bin --row 101 --out ./trace.bin

# 制造一份损坏副本（可信目录不动，翻转一个服务页 + 大诊断页的值区字节）
node dist/corrupt.js ./lcar-data/a.lcar ./lcar-data/a-corrupt.lcar

# 常驻 HTTP 服务（退出时在 stderr 打印 serverPeakRssKiB=<VmHWM>）
node dist/server.js --archive ./lcar-data/a.lcar --port 8080
curl "http://127.0.0.1:8080/query?service=billing&minDurationMs=1300"
curl "http://127.0.0.1:8080/attachments?service=billing&minDurationMs=1300&name=trace.bin"
curl -o trace.bin "http://127.0.0.1:8080/attachment?service=billing&minDurationMs=1300&row=101&name=trace.bin"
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

### 附件（ZIP 包）语义

诊断列的一行可以是一个 ZIP 包（本项目的生成器只写 **method=0 存储、无加密、单卷、
无 ZIP64** 的普通 ZIP；读取器也只接受这一窄画像，其它情况按该行不可读处理）。
对 `--name` / `name=` 指定的附件名，每个返回行得到四态之一：

| 状态 | 含义 | 字节端点行为 |
| --- | --- | --- |
| `present` | ZIP 目录可解析、同名成员存在、非零长度且成员 CRC-32 校验通过 | `GET /attachment` 返回 200 + 原始成员字节（`Content-Length`=成员大小） |
| `empty` | 同名成员存在但长度为 0（仍然可读，与不可读严格区分） | 200 + `Content-Length: 0` |
| `missing` | ZIP 包可读但没有该名字的成员（零字节的行 0 锚点也归为此态） | 404 JSON `status:"missing"`，不交付字节 |
| `unreadable` | 所在 LCAR 诊断页故障；或 ZIP 被截断/EOCD/中央目录损坏；或成员 CRC 不符/加密/不支持压缩 | 409 JSON `status:"unreadable"` + `reason`，不交付任何成员字节 |

隔离粒度：LCAR 页损坏影响该页覆盖的**所有行**；单个 ZIP 截断或某个成员损坏只影响
**那一行的该附件**，同页其它行与后续诊断页照常。附件清单查询会先流式校验整个 LCAR
诊断页的 CRC，再逐行解析 ZIP 中央目录并对命中的成员做增量 CRC；192 MiB 成员也只通过
可复用的 1 MiB 块缓冲处理。字节端点在发送前完成同样的 CRC 预检，随后用
`pipeAttachment` 把成员区间从文件直接泵到 HTTP 响应（带 drain 背压），全程不把成员
读进内存。

默认回放场景的固定夹具（均强制 `service=billing`、`durationMs=1300`，故必在结果中）：

| 行 | 附件 `trace.bin` 的情况 | 完好轮期望 | 坏页轮（大诊断页 CRC 翻转） |
| --- | --- | --- | --- |
| 0 | 零字节原始诊断（非 ZIP 锚点） | `missing` | `missing`（锚点页完好） |
| 101 | 恰好 192 MiB 的存储成员 | `present`，SHA-256 与 `.source.json` 一致 | `unreadable`（整页中毒） |
| 102 | 0 字节成员 | `empty` | `unreadable` |
| 103 | ZIP 内无 `trace.bin` | `missing` | `unreadable` |
| 104 | ZIP 尾部被裁掉（无 EOCD/中央目录） | `unreadable`（truncated） | `unreadable` |
| 105 | 目录完好、一个数据字节翻转 | `unreadable`（member CRC mismatch） | `unreadable` |
| 60001+ | 尾部小 ZIP 页（含若干 0 字节成员行） | 多数 `present` | 仍有 `present` 行（页间隔离） |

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

附件能力（筛选参数与 `/query` 完全一致，行序也是原始行号升序、每行一次）：

- `GET /attachments?service=<名称>&minDurationMs=<整数>&name=<附件名>` → 逐行状态清单：

```json
{
  "service": "billing",
  "minDurationMs": 1300,
  "attachment": "trace.bin",
  "totalRows": 66000,
  "skippedRows": 65932,
  "rows": [
    { "row": 101, "class": "hit", "serviceName": "billing", "durationMs": 1300,
      "attachment": { "status": "present", "name": "trace.bin", "size": 201326592, "crc32": 2170035064 } },
    { "row": 102, "class": "hit",
      "attachment": { "status": "empty", "name": "trace.bin", "size": 0, "crc32": 0 } },
    { "row": 103, "class": "hit",
      "attachment": { "status": "missing", "name": "trace.bin" } },
    { "row": 104, "class": "hit",
      "attachment": { "status": "unreadable", "name": "trace.bin",
        "reason": "zip package truncated: end-of-central-directory record not found" } }
  ],
  "poisonedPages": []
}
```

  `name` 也接受别名 `attachment` / `attachmentName`。`GET /query?...&attachment=<名>`
  是同一清单的便捷别名（不带该参数时 `/query` 行为不变，仍返回每行完整诊断 base64）。

- `GET /attachment?service=&minDurationMs=&row=<行号>&name=<附件名>` → 原始成员字节流：
  成功 `200 application/octet-stream`，带 `Content-Length`、`Content-Disposition`、
  `X-Attachment-CRC32`；`empty` 为 200 且 0 字节；`missing` 为 404；`unreadable` 为
  409 JSON（`status`/`reason`），响应体不含任何附件字节。提供筛选参数时会先确认该行
  属于本次筛选结果集，否则 404；不传筛选参数则按行号直接定位诊断页（工具用途）。
  成员 CRC 在发送前流式预检，发送时以 1 MiB 块 + HTTP drain 背压从归档文件直接泵出。

## 内存与时序设计要点

- 只整读 64 字节文件头与很小的目录；数据页一律按块流式处理。
- blob 页先读偏移表做边界/单调性校验，再按“本次查询实际需要的行”稀疏提取，
  其余窗口仅参与 CRC 不累加内容；普通 `/query` 诊断字节只为最终返回的行保留。
- 附件查询不保留任何诊断/ZIP 字节：只读偏移表与 ZIP 中央目录，命中成员经可复用
  1 MiB 块做增量 CRC；字节端点先校验后分块泵出，192 MiB 附件的服务端驻留内存只有
  块缓冲与运行时堆，实测常驻服务生命周期 VmHWM 约 114–131 MiB（限 160 MiB）。
- 服务名/耗时页本身很小，整页读取仍远低于预算；ZIP 写入器单遍生成+写盘并就地
  回填本地头 CRC，生成器随后按文件回读计算 LCAR 页 CRC。
- 对照回放的每个 CLI 查询都在**全新的短生命周期 Node 进程**中运行；HTTP 两轮各
  启动一个独立常驻 `server.js`（含 192 MiB 下载），峰值 RSS 同时用进程自身读取的
  `/proc/self/status: VmHWM`（服务在 SIGTERM 时打印 `serverPeakRssKiB`）与父进程
  20 ms 轮询的 `VmRSS` 两路度量取较大值。

## 目录结构

```
src/
  format.ts          LCAR v1 二进制布局、编解码与校验常量
  crc.ts             增量 CRC-32（zlib.crc32 封装）+ 文件区间 CRC
  zip.ts             窄画像 ZIP 读取/校验（随机源、EOCD/中央目录、成员 CRC）+ 小 ZIP 构造
  zip-writer.ts      流式存储型 ZIP 写入器（单遍生成、CRC 回填、可写 192 MiB 成员）
  reader.ts          有界内存读取器、hit/review/skip 分类、附件状态查询与字节流
  generator.ts       确定性归档 + ZIP 场景生成器（乱序页、224 MiB 大页、192 MiB 夹具、source.json）
  corrupt.ts         损坏副本构造（目录不动，定向翻转值区字节）
  query-cli.ts       一次性 /query 进程（JSON 到 stdout，峰值 RSS 到 stderr）
  attachment-cli.ts  一次性附件状态查询 / 按行下载进程
  server.ts          常驻 HTTP 服务（/query、/attachments、/attachment、/health）
  replay.ts          一条命令的完好页/坏页双轮 CLI + HTTP 对照回放与断言
  selftest.ts        小归档正确性/损坏/边界/零字节/ZIP 附件自测（42 个断言）
```
