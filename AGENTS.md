# AGENTS.md — Voice Edge AI Agent Guidelines

本文档为所有在此代码库上工作的 AI Agent 提供指引与约束规范。在对项目进行任何修改前，请务必完整阅读并严格遵守以下准则。

---

## 1. 项目架构概述

- **模块化源码与单文件发布产物**：研发期源码按领域组织于 `src/ve/`（无 `src/__init__.py`，通过 `pyproject.toml` 的 `dev-mode-dirs = [".", "src"]` 同步至 `.venv`，无需手动设置 `PYTHONPATH=src`）；通过 `uv run build` 确定性打包为根目录高内聚单文件 `voice_edge.py` 作为对外分发与默认运行入口。
- **构建系统**：采用标准 `hatchling` 构建后端，Wheel 打包目标为 `voice_edge.py`（无需包含 `src/`），开发态 editable 安装同时暴露 `.` 与 `src`。
- **命令行入口**：
  - MCP 模式：`uv run main`
  - HTTP 服务模式：`uv run main --http`
  - 简写别名：`ve`（`uv run ve`）
  - 模块化测试入口：`uv run test`（支持 `--list`、`--domain <name>`、`--tag <tag>` 等过滤；全量运行或命中 `artifact` 用例时自动构建 `test/voice_edge.py` 并一次跑完全部离线测试）
  - 单文件构建入口：`uv run build`（确定性打包并原子输出至根目录 `voice_edge.py`）
- **主要能力**：本地 MLX 模型推理、流式 Edge-TTS、faster-whisper / Apple Speech 转录、macOS 状态栏 HUD 与全局热键、小爱音箱桥接、OpenCode / OpenRouter / Browser 模型中继。

---

## 2. 核心铁律（强制执行）

### 铁律 1：代码必须经过 Ruff 格式化、Ruff 静态检查与 Pyright 类型检查（Format, Lint & Type Check）
- **要求**：任何对 Python 文件的修改，必须在最终交付前运行并通过 Ruff 格式化、Ruff 静态检查与 Pyright 静态类型检查，确保风格统一且 **0 Error / 0 Warning**。
- **执行命令**：
  ```bash
  uv run ruff format src/ voice_edge.py
  uv run ruff check src/ voice_edge.py
  # 或者全局检查
  uv run ruff check .
  uv run pyright src/
  uv run pyright voice_edge.py
  ```
- **配置规则**：遵循 `pyproject.toml` 中的 `[tool.ruff.lint]` 与 Pyright 配置（包含 `E`, `F`, `B`, `ASYNC`, `RUF` 等规则）。不要随意修改该规则集或使用 `# noqa` 逃避校验；调用 `pyright` 时必须严格遵守铁律 9（直接运行 `uv run pyright voice_edge.py`，严禁 Python `subprocess.run(..., timeout=...)` 套壳或分段调用）。

---

### 铁律 2：修改代码后必须同步环境变量登记表（ENV REGISTRY）
- **机制**：`voice_edge.py` 顶部维护了一份 `环境变量登记表 (ENV REGISTRY)`，汇总了全局 230+ 个环境变量的默认值与定义代码行号。
- **要求**：只要在代码中增删行、重构函数或新增环境变量，必须先完成 `ruff format`，再运行自动修复命令以重新通过 AST 对齐登记表行号：
  ```bash
  uv run main --fix-env-registry
  ```
- **输出确认**：确保看到输出 `ENV REGISTRY updated: ...` 或 `ENV REGISTRY already current: ...`。

---

### 铁律 3：必须通过全量自测试（Self-Test）
- **要求**：在交付前，必须运行全量内置自测，确保全部测试用例 100% 通过。
- **执行命令**：
  ```bash
  uv run main --self-test
  ```
- **基线要求**：不得出现任何 `❌ Self-test failed`。

---

### 铁律 4：严禁编写低价值或虚假测试（No Pseudo-Tests）
- **要求**：
  - 自测用例必须真实驱动实际生产执行链路（Real Execution Path），对核心业务逻辑具备实质性断言。
  - **严禁伪测试**：坚决禁止编写「即使把生产代码的核心修复逻辑删除，测试仍然能通过」的低价值虚假测试。
  - 严禁为了虚增测试数量而仅对静态数据结构做无意义断言，或者构造脱离生产运行状态的孤立 Mock。
  - **严禁真实外部路径、真实文件名与抓包样本值**：测试代码（`--self-test` 与 `test/` 下 harness）中**不得出现真实主目录、仓库或模型路径**（如 `/Users/<name>/...`），**不得使用真实用户文件名** 等真实业务/个人文件名，应统一使用 `test.pdf`、`sample_doc.pdf` 等纯虚构占位名），也**不得直接照搬抓包中的真实动态 ID / 缓存键**（如真实的 `blob_id`、`cache_key` 等，应使用 `/contrib_service/ttl_1d/selftest_blob_0001`、`00000000-0000-4000-8000-000000000001` 等明显的合成测试常量）。需要路径时用 `tempfile.mkdtemp()` 或虚构的绝对路径常量（如 `_SELFTEST_WORKSPACE = "/w/workspace"`）；真机 harness 用 `Path(__file__).resolve().parents[1]` 定位仓库，状态库与缓存写入临时目录。

---

### 铁律 5：严禁未经允许擅自改变 Git 文件状态（No Unauthorized Git Add / Stage / Unstage / Commit）
- **核心禁令**：AI Agent **绝对禁止**在没有得到用户明确许可的情况下执行任何改变 Git 暂存区（Index）或提交历史的命令：
  1. **严禁擅自 Unstage**：绝对禁止执行 `git restore --staged`、`git reset`、`git rm --cached` 等任何将用户已暂存（staged）文件取消暂存的操作！用户已暂存的内容由用户全权掌控，Agent 绝无权利触碰、撤销或改变其暂存状态。
  2. **严禁擅自 Stage / Commit**：绝对禁止未经用户明确许可自动执行 `git add`、`git stage` 或 `git commit`。
  3. **授权 Commit 时 Message 必须详尽**：如果用户明确授权执行 `git commit`，Commit Message 必须写得详细完整（包含清晰的标题行与分条正文，详述本次提交的背景根因、各模块具体修复/改动点以及验证结果），严禁只写笼统的一句话标题。
- **工作区规范**：Agent 自身的代码修改在完成验证（通过自测与 Ruff）后，保留在工作区中向用户汇报，等待用户指令。**严禁以「遵守未提交规则」为借口去擅自 unstage 用户已暂存的文件，严禁以任何理由改变任何文件的现有 Git 状态**。

---

### 铁律 6：绝对禁止暂存或提交 `.memory/` 目录
- **要求**：`.memory/` 目录（包含每日记录、长期记忆 `MEMORY.md` 以及各专项业务设计规范如 OpenCode 缓存机制等）仅用于本地 Agent 运行上下文维护。**绝对不要执行 `git add .memory/` 或将其提交到版本控制中（DO NOT stage or commit `.memory/`）**。

---

### 铁律 7：绝对禁止自行启动或关闭脚本
- **要求**：AI Agent **绝对禁止**在没有得到用户明确许可的情况下自动或停止 voice_edge.py 脚本。

---

### 铁律 8：注释不得引用外部文件，不得写外部文件的版本号，不得写日期
- **要求**：`voice_edge.py`（及任何脚本）的注释/docstring 中**绝对禁止**引用任何外部文件，包括但不限于：
  - 抓包文件；
  - 外部二进制/ bundle 路径；
  - 外部源码文件；
  - 二进制地址/偏移。
- **版本号禁令**：注释中**绝对禁止**出现外部文件的版本号。版本号只能作为**线上协议常量值**存在，不得写进任何注释文字。
- **日期禁令**：注释中**绝对禁止**出现日期。
- **抓包样本与真实文件名禁令**：注释与测试代码中**绝对禁止**使用真实用户文件名或抓包中捕获的真实动态 `blob_id`、`cache_key` 等会话样本值。
- **允许的写法**：注释只描述协议本身（message 名、字段号、wire 形状、取值语义），出处一律写**不带文件、不带版本、不带日期**的表述；测试统一使用虚构文件名与合成常量。
- **理由**：外部文件会移动/删除/过期，注释引用它们会迅速腐烂成误导；版本号写进注释会在 app 升级后变成错误信息。协议事实（字段、取值）才是唯一需要沉淀在注释里的东西。

---

### 铁律 9：严禁在 `bash` / Python 中用 `subprocess.run(..., timeout=...)` 套壳调用 `pyright` 或分段跑 `pyright`
- **原因**：`.venv/bin/pyright` 是 Python 包装入口（`pyright.cli:entrypoint`），内部会派生独立的 `node .../pyright/dist/index.js` 子进程。使用 `python -c "subprocess.run(['.venv/bin/pyright', ...], timeout=...)"` 超时中断时，`subprocess.run` 仅向父包装进程发送 `SIGKILL`，不会清理子进程组（`os.killpg`），导致 `node` 变成孤儿进程在后台持续 100% CPU 满载运行并叠加耗尽整机内存。
- **要求**：
  1. **绝对禁止**用 Python `subprocess.run(..., timeout=...)` 套壳运行 `pyright`；
  2. **绝对禁止**将 `voice_edge.py` 切分成多个临时片段循环调用 `pyright`；
  3. 同一时间最多只允许运行 **1 个** 后台任务，若任务超时或卡死必须立即终止并确保清理整个进程树（含 `node` 子进程），绝不允许残留孤儿进程。

---

### 铁律 10：严禁参考用户未提供的旧 Debug 日志
- **要求**：在排查问题时，**绝对不要参考用户没有明确提供给你的旧 debug 日志**（例如 `/tmp` 或 `/var/folders` 下早期的历史 `ve_gemini_debug_*` 目录）。旧日志可能基于不同版本的脚本生成，盲目参考会造成严重误导。仅允许查看用户明确指定的会话/日志路径，或当前正在运行的最新实时会话日志。

---

### 铁律 11：如果发生用户端连接中断，立即输出正文报告进度
- **要求**：用户端连接中断，一般是因为脚本存在 bug, 当前对话已不能继续, 不得继续空转做无用的思考或尝试，不得继续揣测连接断开原因，立即输出正文报告进度并等待用户进一步指令。

---

## 3. 标准开发与提交流程

在处理任何涉及代码修改的请求时，Agent 必须按顺序执行以下闭环：

```mermaid
flowchart TD
    A[阅读需求与相关代码] --> B[在 src/ve/ 实施修改]
    B --> S[源码检查与全量测试: ruff / pyright src/ & uv run test]
    S --> U[确定性打包至根目录: uv run build]
    U --> C[语法编译: uv run python -m py_compile voice_edge.py]
    C --> E[代码格式化: uv run ruff format voice_edge.py]
    E --> D[行号同步: uv run main --fix-env-registry]
    D --> F[代码检查: uv run ruff check voice_edge.py]
    F --> P[类型检查: uv run pyright voice_edge.py]
    P --> G[全量自测: uv run main --self-test]
    G --> H{全部检查通过?}
    H -- 否 --> B
    H -- 是 --> I[更新本地 .memory/ 记录并向用户汇报]
```

1. **模块化源码校验与全量测试**：
   - `uv run ruff format --check src/` 与 `uv run ruff check src/`
   - `uv run pyright src/`（必须 0 errors / 0 warnings）
   - `uv run test`（自动构建 `test/voice_edge.py` 并一次跑完全部离线源码与产物/双态测试）
2. **确定性打包至根目录**：
   - `uv run build`（经同目录临时文件 `fsync` + `os.replace` 原子更新根目录 `voice_edge.py`）
3. **语法检查**：`uv run python -m py_compile voice_edge.py`
4. **代码格式化**（必须在行号同步前执行）：`uv run ruff format voice_edge.py`
5. **对齐行号**：`uv run main --fix-env-registry`（确认 `ENV REGISTRY already current: ...`）
6. **代码检查**：`uv run ruff check voice_edge.py`（必须 0 errors / 0 warnings）
7. **类型检查**：`uv run pyright voice_edge.py`（必须 0 errors / 0 warnings）
8. **自测验证**：`uv run main --self-test`（必须全量 100% 通过，不得出现任何失败）
9. **记忆更新与汇报**：在本地 `.memory/YYYY-MM-DD.md` 记录重大架构变更与决策背景；保持所有修改严格处于**未暂存状态（unstaged）**，向用户清晰汇报改动细节，**严禁擅自执行 git add 或 git commit，等待用户指示与审查授权**。
