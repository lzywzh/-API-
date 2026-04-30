
# 高并发 API 限流与计费网关

一个功能完整的 API 网关系统，提供令牌桶限流、多用户层级计费、并发控制、熔断降级等核心功能。

## 功能特性

### 核心功能
- **令牌桶限流算法**：支持平滑限流与突发流量处理
- **多用户层级**：免费版、标准版、高级版三个层级，配置差异化
- **计费系统**：支持按请求计费、余额管理、交易记录
- **并发控制**：异步读写锁、CAS 操作，保证高并发下的数据一致性
- **熔断降级**：服务熔断、紧急模式、自动恢复
- **异步日志**：高性能异步日志系统
- **持久化**：SQLite 数据库存储，支持状态快照恢复

### 用户层级配置

| 层级 | QPS | 突发容量 | 日配额 | 单次费用 | 最大并发 |
|------|-----|----------|--------|----------|----------|
| 免费版 | 10 | 50 | 1000 | 0 | 5 |
| 标准版 | 50 | 200 | 10000 | 0.01 | 20 |
| 高级版 | 200 | 1000 | 100000 | 0.005 | 100 |

## 项目结构

```
.
├── main.py              # 应用入口
├── config.py            # 配置管理
├── requirements.txt     # 依赖列表
└── app/
    ├── core/            # 核心模块
    │   ├── rate_limiter.py    # 令牌桶限流
    │   ├── billing.py         # 计费系统
    │   └── concurrency.py     # 并发控制
    ├── fallback/        # 降级熔断
    │   └── circuit_breaker.py # 熔断器
    ├── logging/         # 日志模块
    │   └── async_logger.py    # 异步日志
    ├── middleware/      # 中间件
    │   └── gateway_middleware.py # 网关中间件
    ├── models/          # 数据模型
    │   └── database.py        # 数据库模型
    └── routes/          # 路由
        └── gateway_routes.py  # 网关路由
```

## 快速开始

### 环境要求
- Python 3.9+
- pip

### 安装依赖

```bash
pip install -r requirements.txt
```

### 启动服务

```bash
python main.py
```

服务将在 `http://localhost:8000` 启动。

### 访问文档

- API 文档：`http://localhost:8000/docs`
- OpenAPI 规范：`http://localhost:8000/openapi.json`
- 健康检查：`http://localhost:8000/health`

## API 使用

### 认证方式

通过请求头或查询参数传递 API Key：

```bash
# 请求头方式
curl -H "X-API-Key: your_api_key" http://localhost:8000/api/endpoint

# 查询参数方式
curl "http://localhost:8000/api/endpoint?api_key=your_api_key"
```

### 响应头说明

网关会在响应中返回以下头信息：

| 头名称 | 说明 |
|--------|------|
| X-RateLimit-Limit | 每秒请求限制 |
| X-RateLimit-Remaining | 剩余令牌数 |
| X-RateLimit-Reset | 重置时间戳 |
| X-Burst-Capacity | 突发容量 |
| X-Billing-Tier | 用户层级 |
| X-Billing-Balance | 当前余额 |
| X-Billing-Daily-Requests | 今日请求数 |
| X-Billing-Daily-Quota | 今日配额 |

### 错误状态码

| 状态码 | 说明 |
|--------|------|
| 401 | 未授权（缺少或无效的 API Key） |
| 402 | 需要付款（余额不足） |
| 403 | 禁止访问（账户停用） |
| 429 | 请求过多（限流或配额超限） |
| 503 | 服务不可用（紧急模式或临时问题） |

## 配置说明

通过环境变量或 `.env` 文件配置：

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| DATABASE_URL | sqlite:///./gateway.db | 数据库连接字符串 |
| RATE_LIMITER_CLEANUP_INTERVAL | 300 | 限流桶清理间隔（秒） |
| LOG_BUFFER_SIZE | 1000 | 日志缓冲区大小 |
| LOG_FLUSH_INTERVAL | 5.0 | 日志刷新间隔（秒） |
| LOG_DIR | ./logs | 日志目录 |
| FALLBACK_ENABLED | True | 启用降级策略 |
| CIRCUIT_BREAKER_FAILURE_THRESHOLD | 5 | 熔断器失败阈值 |
| CIRCUIT_BREAKER_RECOVERY_TIMEOUT | 30 | 熔断器恢复超时（秒） |
| MAX_REQUESTS_PER_SECOND | 10000 | 全局最大 QPS |

## 开发

### 运行开发服务器

```bash
python main.py
```

服务器将在 `0.0.0.0:8000` 启动，支持热重载。

## 技术栈

- **Web 框架**：FastAPI
- **ASGI 服务器**：Uvicorn
- **数据库**：SQLAlchemy + SQLite
- **数据验证**：Pydantic
- **配置管理**：Pydantic Settings

## 许可证

MIT License
