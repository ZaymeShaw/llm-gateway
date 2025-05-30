# 限流与分流系统 - 核心逻辑说明

## 📖 概述

本系统实现了基于场景的并发限流和流量分配机制，支持场景间的流量借用、热配置更新和服务降级。核心特性包括：

- 🎯 **基于场景的并发控制**：每个场景独立配置最小和额外并发数
- 🔄 **智能流量借用**：场景间可以借用空闲并发资源
- 🔥 **热配置更新**：配置文件修改后实时生效，无需重启
- 🛡️ **服务降级**：Redis不可用时自动降级，保证业务正常运行
- 📊 **实时监控**：提供详细的并发使用状态查询

## 🏗️ 核心架构

### 数据结构设计

系统使用Redis存储4种类型的计数器：

```
rate_limit:{scenario}:self      # 场景自用并发数
rate_limit:{scenario}:borrowed  # 场景借用并发数  
rate_limit:{scenario}:lent      # 场景被借出并发数
```

### 业务逻辑流程

```mermaid
graph TD
    A[请求到达] --> B{限流开启?}
    B -->|否| C[直接放行]
    B -->|是| D{Redis可用?}
    D -->|否| E[服务降级放行]
    D -->|是| F[检查场景自用配额]
    F --> G{自用配额充足?}
    G -->|是| H[使用自用配额]
    G -->|否| I{配置了借用场景?}
    I -->|否| J{raise_on_limit?}
    I -->|是| K{借用配额充足?}
    K -->|否| J
    K -->|是| L{目标场景可借出?}
    L -->|否| J
    L -->|是| M[使用借用配额]
    J -->|是| N[返回429错误]
    J -->|否| O[继续处理]
    H --> P[处理业务逻辑]
    M --> P
    O --> P
    P --> Q[释放配额]
```

## ⚙️ 配置说明

### 配置文件格式 (`rate_limit_config.json`)

```json
{
  "enable_rate_limit": true,
  "scenario_a": {
    "min": 5,
    "extra": 3,
    "overflow_to_scenario": "scenario_b",
    "raise_on_limit": true,
    "ttl": 300
  },
  "scenario_b": {
    "min": 10,
    "extra": 0,
    "raise_on_limit": false,
    "ttl": 300
  }
}
```

### 参数详解

| 参数 | 类型 | 说明 | 默认值 |
|------|------|------|--------|
| `enable_rate_limit` | bool | 全局限流开关 | true |
| `min` | int | 场景最小保证并发数 | 1 |
| `extra` | int | 场景可借用的额外并发数 | 0 |
| `overflow_to_scenario` | string | 借用目标场景名称 | null |
| `raise_on_limit` | bool | 超限时是否返回429错误 | true |
| `ttl` | int | 并发计数过期时间(秒) | 300 |

## 🎯 核心算法逻辑

### 1. 并发分配策略

#### 优先级顺序：
1. **自用配额优先**：优先使用场景自己的`min`配额
2. **借用配额次之**：自用配额用完后，尝试借用`extra`配额
3. **严格限制检查**：借用数量不能超过配置的`extra`值

#### 借用条件：
```python
# 借用成功的4个必要条件：
1. extra > 0  # 配置了额外配额
2. overflow_to_scenario 存在  # 配置了借用目标
3. 当前借用数 < extra  # 未超过借用限制
4. 目标场景有空余容量  # 目标场景可供借用
```

### 2. 容量计算公式

```python
# 场景总容量
scenario_total_capacity = min + extra

# 场景当前使用量  
scenario_current_usage = self_used + borrowed_used

# 目标场景可借出容量
overflow_available = overflow_min - (overflow_self_used + overflow_lent_used)

# 场景可借用配额
scenario_borrowable = min(extra - borrowed_used, overflow_available)
```

### 3. 状态转换

```
[空闲] --获取自用配额--> [自用中] --释放--> [空闲]
[自用满] --获取借用配额--> [借用中] --释放--> [自用满]
[借用满] --请求--> [限流/继续]
```

## 🚦 限流行为说明

### raise_on_limit = true
- 超过并发限制时返回HTTP 429状态码
- 请求被直接拒绝

### raise_on_limit = false  
- 超过并发限制时不返回429错误
- 请求正常处理，但不消耗并发配额
- 用于软限流场景

## 🔄 借用机制详解

### 借用场景示例

假设配置：
```json
{
  "web_api": {
    "min": 5,
    "extra": 3, 
    "overflow_to_scenario": "batch_job"
  },
  "batch_job": {
    "min": 10,
    "extra": 0
  }
}
```

#### 场景分析：

| web_api使用情况 | batch_job使用情况 | 结果 |
|-----------------|-------------------|------|
| 0-5个并发 | 任意 | 使用web_api自用配额 |
| 6个并发 | 0-9个并发 | 从batch_job借用1个 |
| 8个并发 | 0-7个并发 | 从batch_job借用3个(最大) |
| 8个并发 | 8-10个并发 | 无法借用，触发限流 |

### 借用状态追踪

```python
# Redis键值示例
rate_limit:web_api:self = 5      # web_api自用5个
rate_limit:web_api:borrowed = 2  # web_api借用2个  
rate_limit:batch_job:self = 7    # batch_job自用7个
rate_limit:batch_job:lent = 2    # batch_job借出2个

# 计算结果
web_api总使用 = 5 + 2 = 7
batch_job总使用 = 7 + 2 = 9
batch_job可借出 = 10 - 9 = 1
web_api还能借用 = min(3-2, 1) = 1
```

## 🛠️ 使用方法

### 基本用法

```python
# 初始化
rate_limiter = OptimizedRateLimiter(redis_client, 'config.json')

# 方式1：手动控制
result = rate_limiter.acquire_concurrency("web_api")
if result.success:
    try:
        # 处理业务逻辑
        process_request()
    finally:
        rate_limiter.release_concurrency("web_api", result)

# 方式2：上下文管理器（推荐）
with rate_limiter.concurrency_limit("web_api") as result:
    if result.success:
        process_request()
```

### 监控查询

```python
# 查看场景状态
status = rate_limiter.get_scenario_status("web_api")
print(f"自用: {status['scenario_self_used']}")
print(f"借用: {status['scenario_borrowed_used']}")
print(f"总用: {status['scenario_total_used']}")
```

## 🔧 高级特性

### 1. 热配置更新
- 系统自动检测配置文件修改时间
- 配置变更实时生效，无需重启服务
- 支持动态调整限流参数

### 2. 服务降级
```python
# Redis不可用时的处理策略
if not redis_available():
    return AcquireResult(success=True, borrow_type="redis_unavailable")
    # 业务正常处理，不进行流量控制
```

### 3. TTL自动清理
- 并发计数器支持TTL自动过期
- 防止长时间占用导致的配额泄露
- 默认5分钟过期时间

## 📊 监控指标

### 关键指标

1. **场景并发使用率**：`current_usage / total_capacity`
2. **借用比例**：`borrowed_usage / total_usage`  
3. **限流触发率**：`rejected_requests / total_requests`
4. **目标场景压力**：`lent_usage / available_capacity`

### 告警建议

- 场景使用率 > 80%：容量不足告警
- 借用比例 > 50%：流量分配不均告警  
- 限流触发率 > 5%：限流频繁告警
- Redis异常：服务降级告警

## 🐛 故障排查

### 常见问题

1. **借用不生效**
   - 检查是否配置了`overflow_to_scenario`
   - 确认`extra > 0`
   - 验证目标场景有可借用容量

2. **配额泄露**
   - 检查`acquire`后是否正确调用`release`
   - 验证TTL配置是否合理
   - 查看Redis键的过期时间

3. **服务降级频繁**
   - 检查Redis连接稳定性
   - 确认网络延迟是否过高
   - 考虑增加Redis重试机制

## 📈 性能优化

### Lua脚本优势
- 原子性操作，避免并发问题
- 减少网络往返次数
- 提高执行效率

### 建议配置
- TTL设置：根据业务特点调整过期时间
- 连接池：使用Redis连接池提高性能
- 监控频率：避免过于频繁的状态查询

## 🔒 安全考虑

1. **配置文件安全**：限制配置文件访问权限
2. **Redis安全**：配置Redis访问认证
3. **异常处理**：避免敏感信息泄露
4. **资源隔离**：不同环境使用不同Redis实例

---

*本文档详细说明了限流系统的核心逻辑和使用方法，如有疑问请查看源码注释或联系开发团队。*