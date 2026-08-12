# sample_datas/ — 开发期真实健康数据导出的存放区

## 用途

本目录在 ingest 开发期间存放**真实的个人健康数据导出**,以便在编写解析器
(`ingest/<name>.py`)和 migration 之前,先分析每个 Source 类型的文件格式。

子目录与 `CONTEXT.md` 定义的 Source 类型一一对应:

| 目录        | Source 类型        | 预期文件格式                                  |
| ----------- | ------------------ | --------------------------------------------- |
| `fit/`      | Activity           | `.fit` 文件(Garmin FIT SDK)                  |
| `heart/`    | Heart Rate Sample  | HeartWatch 导出的 CSV / JSON                  |
| `sleep/`    | Sleep Session      | AutoSleep 导出的 JSON / CSV                   |
| `cpap/`     | CPAP Session       | ResMed AirSense 10 导出(SD 卡 / MyAir)      |
| `body/`     | Body Measurement   | 薄荷健康的体测截图                            |

## 隐私 —— 关键

**严禁将真实健康数据提交到 git。** `AGENTS.md` 将此作为硬性规则,`.gitignore`
也已配置为忽略 `sample_datas/<子目录>/` 下的所有内容,但 `.gitkeep` 文件和
本 README 例外。

每次新增文件前:

1. 再次确认 `.gitignore` 仍覆盖该文件扩展名。
2. 运行 `git status`,确认新文件**没有**出现在待提交变更中。
3. 永远不要把文件原文粘贴进 commit、PR、文档或 ADR。在书面描述格式时,只引用
   结构(表头、字段名),不要引用真实时间戳或具体数值。

## 这里 vs. `tests/fixtures/` 的区别

- `sample_datas/` → **真实**导出,用于开发期格式分析。已 gitignore。
- `tests/fixtures/` → **小体量、脱敏、合成**的样本,供测试套件使用。入库。
  详见 `AGENTS.md`。
