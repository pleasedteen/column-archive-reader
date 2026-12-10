# LCAR — 本地列式二进制归档读取服务

一个单 Node.js 进程、零运行时第三方依赖的本地服务，用于运维复查历史调用：从列式二进制
归档中找出**指定服务**里**耗时达到门限**的调用，并取回每行的**原始诊断字节**。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，`npm install` 只装编译期类型）
- 归档：三列（服务名 / 耗时毫秒 / 诊断字节），各列独立分页，页在文件中乱序排列
- **批次凭据**：归档交接时运维单独保管一份 32 字节（≤ 64 字节）的 SHA-256 凭据；
  离线查询必须出示凭据确认批次，整包被换或目录无法确认时客户端只收到失败回执、零行
- **抗换页**：目录为每页登记 SHA-256（由凭据间接背书）。换入页即使长度和 CRC-32 都与
  原页相同，也只使该页覆盖的列段不可用，其余行照常判定并返回原始诊断
- 有界内存：224 MiB 的大诊断页按 1 MiB 块流式读取并增量校验（CRC-32 + SHA-256）
- 一条命令完成“生成 → 完好轮 → 换页轮 → 整包被换轮 → 目录被改轮 → 逐行核对 →
  RSS/时限断言”的对照回放

## 快速开始

```bash
npm install          # 仅安装 typescript / @types/node（编译期）
npm run build        # tsc 编译到 dist/
npm test             # 小归档上的功能/损坏/换页/凭据自测（36 个断言）

# 一条命令的对照回放（默认 6.6 万行、224 MiB 诊断大页、门限 1300ms、服务 billing）
npm run replay -- --data-dir ./lcar-data
```

回放输出完好轮/换页轮的逐行核对表（按原始行号、每行一次）、两个失败回执轮的收据、
各自峰值 RSS 与总耗时，并在完好轮或换页轮峰值 RSS 超过 160 MiB、或总时长超过 80 s
时以非零码退出。

单独使用各组件：

```bash
# 归档生成器（行数、大页 MiB 可选）；凭据写入 <归档>.cred（32 字节），并打印 hex
node dist/generator.js ./lcar-data/a.lcar [rows=66000] [bigPageMiB=224]

# 一次性查询（独立短生命周期进程，stderr 打印 peakRssKiB）
node dist/query-cli.js --archive ./lcar-data/a.lcar --service billing --min-duration-ms 1300 \
  --credential-file ./lcar-data/a.lcar.cred     # 或 --credential <64 位 hex>

# 制造换页副本（目录不动；换入页长度、CRC-32 与原页相同，内容不同）
node dist/corrupt.js forge-page ./lcar-data/a.lcar ./lcar-data/a-forged.lcar ./lcar-data/a.lcar.cred

# 制造目录被改副本（凭据对不上 → 失败回执）
node dist/corrupt.js tamper-catalog ./lcar-data/a.lcar ./lcar-data/a-catbad.lcar ./lcar-data/a.lcar.cred

# 常驻 HTTP 服务
node dist/server.js --archive ./lcar-data/a.lcar --credential-file ./lcar-data/a.lcar.cred --port 8080
curl "http://127.0.0.1:8080/query?service=billing&minDurationMs=1300"
```

## 批次凭据与失败回执

- 凭据 = `SHA-256(文件头 64B ‖ 目录帧头 28B ‖ 目录体)`，恰好 32 字节（≤ 64 字节上限）。
  目录体内每页登记该页载荷的 SHA-256，因此这一份凭据确认了文件头、目录以及
  传递意义上的每一页内容。生成器把凭据写进独立的 `<归档>.cred`，归档包本身不含凭据。
- 查询前先用凭据核对“文件头 + 目录帧”的指纹（常数时间比较）：
  - 对得上 → 批次确认，正常查询，逐页以 CRC-32 + SHA-256 验证；
  - 对不上（整包被换、目录被改、文件头被改、目录越界/截断）→ **失败回执**：
    CLI 在 stdout 打印 `{"ok":false,"batch":"rejected","error":{"code":"BATCH_NOT_CONFIRMED",...},"rows":[]}`
    并以退出码 3 结束；HTTP 服务返回 **409** 与同形 JSON。客户端收不到任何行。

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
**SHA-256 与目录登记不符（换页/伪造）**。最终结果按原始行号排序，每行只出现一次。

## 归档格式 LCAR v2（公开规范）

所有多字节整数均为小端。文件布局：

```
+----------------------------+ 偏移 0
| 文件头 64 字节              |
+----------------------------+ HEADER_SIZE(64)
| 数据页（顺序与行号无关）     |
| ...                        |
+----------------------------+
| 目录页（凭据背书，位于末尾） |
+----------------------------+ EOF
```

### 文件头（64 字节）

| 偏移 | 类型 | 含义 |
| --- | --- | --- |
| 0  | u32 | 文件头魔数 `LCAR`（小端数值 0x5241434C） |
| 4  | u32 | 格式版本 = 2 |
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

### 目录页（凭据背书）

帧编码为 CATALOG；载荷前 4 字节为条目数，随后每条目 72 字节：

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
| 40 | 32 字节 | 该页载荷 SHA-256 |

目录给出每页的实际字节范围、所属列、覆盖行段与两种摘要；读取器先用凭据确认目录，
再逐条核对帧头与目录的列/编码/行段/页界一致性，任一不符即把该页标记为故障页
（该列段不可用）。

### 校验

- CRC-32 采用 ISO 3309 / ITU-T V.42 多项式（与 zlib/gzip 相同），通过 Node 22 的
  `zlib.crc32(chunk, prev)` 增量计算，大页无需整体进内存即可逐块校验。
- SHA-256 用 `crypto.createHash` 随块增量更新。CRC-32 只负责发现随机损坏——它可被
  伪造（换入页可以保持长度与 CRC 不变）；真正为页面背书的是目录里的 SHA-256，
  而目录本身由 32 字节批次凭据背书。

## 回执与 HTTP 接口

成功（批次已确认）：

```json
{
  "ok": true,
  "batch": "confirmed",
  "service": "billing",
  "minDurationMs": 1300,
  "totalRows": 66000,
  "skippedRows": 65937,
  "rows": [
    { "row": 0, "class": "hit", "serviceName": "billing", "durationMs": 1300,
      "diag": { "readable": true, "dataBase64": "" } }
  ],
  "poisonedPages": []
}
```

失败（整包被换 / 目录无法确认；CLI 退出码 3，HTTP 409）：

```json
{
  "ok": false,
  "batch": "rejected",
  "error": { "code": "BATCH_NOT_CONFIRMED", "message": "batch credential mismatch ..." },
  "rows": []
}
```

- `GET /health` → `{"ok":true}`
- `GET /query?service=<名称>&minDurationMs=<整数>` → 上述两种回执之一

## 内存与时序设计要点

- 只整读 64 字节文件头与很小的目录；数据页一律按块流式处理。
- blob 页先读偏移表做边界/单调性校验，再按“本次查询实际需要的行”稀疏提取，
  其余窗口仅参与 CRC/SHA-256 不累加内容；诊断字节只为最终返回的行保留。
- 复用单个 1 MiB 块缓冲；服务名/耗时页本身很小，整页读取仍远低于预算。
- 对照回放的每个查询都在**全新的短生命周期 Node 进程**中运行，峰值 RSS 同时用进程
  自身读取的 `/proc/self/status: VmHWM` 与父进程轮询的 `VmRSS` 两路度量取较大值。
- 换入页伪造器（`corrupt.ts` + `crcforge.ts`）演示 CRC-32 的可伪造性：改动内容后
  求解末尾 4 字节使 CRC 复原（GF(2) 上线性方程组，32×32 高斯消元），以此验证
  “同长同 CRC 换页”也只能毒化该页自己的列段。

## 目录结构

```
src/
  format.ts     LCAR v2 二进制布局、编解码与校验常量
  crc.ts        增量 CRC-32（zlib.crc32 封装）
  crcforge.ts   CRC-32 伪造器（测试工具：同长同 CRC 换页）
  credential.ts 批次凭据（32B SHA-256）计算、解析与常数时间比对
  reader.ts     有界内存读取器、批次确认与 hit/review/skip 查询语义
  generator.ts  确定性归档生成器（乱序页、独立分页、224 MiB 流式大页、.cred 凭据）
  corrupt.ts    换页/目录篡改副本构造（目录不动）
  query-cli.ts  一次性查询进程（回执 JSON 到 stdout，峰值 RSS 到 stderr）
  server.ts     常驻 HTTP 服务（批次不确认 → 409 回执）
  replay.ts     一条命令的对照回放与断言
  selftest.ts   小归档正确性/损坏/换页/凭据自测
```
