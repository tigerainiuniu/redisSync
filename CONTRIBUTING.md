# 贡献指南

问题和补丁通过 [Issues](https://github.com/tigerainiuniu/redisSync/issues) 与 [Pull Requests](https://github.com/tigerainiuniu/redisSync/pulls) 提交。

## 开发环境

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e ".[dev]"
```

常驻服务入口是 `run_sync_service.py`。`redis-sync` 命令用于一次性迁移、数据比较和连接信息查询，两者使用的配置格式不同，修改配置处理时需分别检查。

## 修改和验证

先运行相关模块的测试，提交前再执行全量测试和配置检查：

```bash
python3 -m pytest -q
python3 -m compileall -q redis_sync run_sync_service.py
python3 run_sync_service.py --config config.yaml.example --check-config
git diff --check
```

测试需要在本机绑定临时端口。测试命令在本地执行，仓库不配置 CI 工作流。

涉及同步逻辑的修复应包含能复现原问题的回归测试。涉及连接和重试时，检查断线、部分目标失败、超时及停机；涉及数据同步时，检查删除、TTL、过滤范围和二进制键名。

需要真实 Redis 时，可使用 [五实例联调环境](docker/redis-five/USAGE.txt)。其中的冒烟脚本会写入测试数据，只连接专门的测试实例。

## 代码和文档

沿用所在模块的写法，避免夹带整文件格式化。注释说明约束、协议差异和边界条件，不重复代码本身。日志保留目标名、操作、错误和必要的统计值，使用日志级别区分成功与失败。

配置项变化同步更新 `config.yaml.example`；行为、接口或部署方式变化同步更新 `README.md`。依赖变化要验证支持的 Python 和 Redis 客户端版本。

主要模块：

| 模块 | 职责 |
| --- | --- |
| `sync_service.py` | 服务生命周期、目标恢复、SCAN 检查点 |
| `unified_incremental_service.py` | 实时命令处理、多目标分发 |
| `psync_incremental_handler.py`、`redis_protocol.py` | 复制握手、流解析、offset 和缓存 |
| `key_sync.py`、`full_migration_handler.py` | 键读取、TTL、RESTORE 及兼容处理 |
| `connection_manager.py` | 连接创建、重试与关闭 |
| `config.py`、`web_ui.py` | 配置校验、状态接口与访问控制 |

## 提交说明

一次提交围绕一个问题。提交信息可使用 `fix:`、`feat:`、`docs:`、`test:` 或 `refactor:` 前缀。

PR 说明触发条件、修改后的行为和实际运行的验证；尚未验证的场景也应写清楚。报告问题时附上 Python、redis-py、Redis 版本以及去掉密码、令牌后的配置和日志。
