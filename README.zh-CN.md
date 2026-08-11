# somanex

[English](README.md) | [简体中文](README.zh-CN.md)

> **本地化的个人健康与运动数据分析,通过 MCP 接入大模型。**

somanex 把你的个人健康和运动数据——骑行 / 跑步的 `.fit` 文件、睡眠
(AutoSleep)、心率 (HeartWatch)、呼吸机 (瑞思迈 S10)、身体测量——导入本地
存储,再通过 [Model Context Protocol](https://modelcontextprotocol.io)
暴露给大语言模型。用自然语言提问,得到基于你自己数据的回答。

- **本地化优先。** 数据始终留在你的机器上,不上云、不注册、不遥测。
- **不绑定大模型。** 兼容任何 MCP 客户端——目前支持
  [ZCode](https://z.ai),后续规划支持 Codex、Claude Desktop 等。
- **跨源综合分析。** 项目核心目标:把睡眠、心率、呼吸机、身体测量、训练
  数据综合起来,呈现一个完整的健康与运动表现图景。
- **完全开源。** Apache 2.0 协议。

## 当前状态

🚧 **Pre-alpha。** 架构与决策已记录(见 [`CONTEXT.md`](CONTEXT.md) 与
[`docs/adr/`](docs/adr));各数据源的导入与分析正在开发中。

| 数据源 | 状态 |
| --- | --- |
| `.fit`(码表 / Strava) | 规划中 |
| AutoSleep(睡眠) | 规划中 |
| HeartWatch(心率) | 规划中 |
| 瑞思迈 S10(呼吸机) | 规划中 |
| 薄荷健康(身体测量,经 OCR) | 规划中 |

## 快速开始

somanex 是一个命令 `somanex`,通过子命令工作。**你在哪个目录运行,数据
就存在哪个目录**(这个目录就是一个 workspace)。

```bash
# 安装(需要先有 uv)
uv tool install somanex

# 在当前目录创建一个 workspace
mkdir my-health && cd my-health
somanex init

# 导入一个 .fit 文件
somanex ingest ~/Downloads/ride.fit
```

### 接入 MCP 客户端

把你的 MCP 客户端指向 `somanex mcp` 命令。ZCode 配置示例:

```jsonc
{
  "mcpServers": {
    "somanex": {
      "command": "somanex",
      "args": ["mcp"],
      "cwd": "/workspace/的/绝对/路径"
    }
  }
}
```

然后就可以问:"上周的骑行表现和睡眠有什么关系?" 或 "我的呼吸机压力
需要调整吗?"

## 工作原理

```
大模型客户端  ──MCP──▶  somanex 服务端(Python)
                          │
            ┌─────────────┼─────────────┐
            ▼             ▼             ▼
          analyze       query         ingest
            │             │             │
            └─────────────┴─────────────┘
                          ▼
                  Store(SQLite + 本地原始文件)
```

分析是**确定性的**——由 Python 编写的规则与统计完成——大模型的作用是
把结果"叙述"出来,而不是对原始测量值做医疗判断。详见
[ADR-0005](docs/adr/0005-analysis-is-deterministic-llm-narrates.md)。

完整设计及每个决策的理由,见 [`CONTEXT.md`](CONTEXT.md)(领域术语表)与
[`docs/adr/`](docs/adr)。

## 隐私

somanex 在设计上就是本地化的。你的健康数据始终留在本机,不上传任何东西。
唯一的网络流量发生在你的 MCP 客户端与你选择的模型服务商之间(且只传递你
主动要求分析的内容,而非整个数据库)。

## 贡献

欢迎贡献。请阅读 [CONTRIBUTING.md](CONTRIBUTING.md)。所有代码与文档使用的
领域语言定义在 [`CONTEXT.md`](CONTEXT.md) 中——提 PR 前请先阅读。

## 协议

Apache License 2.0,见 [LICENSE](LICENSE)。
