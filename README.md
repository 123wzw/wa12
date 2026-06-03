# Distributed Task Queue

基于 Redis 的分布式任务队列系统，提供 API 接口、WebSocket 实时监控、死信队列和回调重试机制。

## 架构概览

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   API Server    │────▶│     Redis       │────▶│   Worker Pool     │
│  (Port 3000)  │     │  Task Queue     │     │  (Task Worker)  │
└─────────────────┘     └─────────────────┘     └─────────────────┘
                                      │
                                      ▼
                              ┌─────────────────┐
                              │  Monitor Server  │
                              │  (WebSocket)      │
                              │  Port 3002      │
                              └─────────────────┘
```

## 项目结构

```
src/
├── config/
│   ├── index.js          # 配置文件
│   └── redis.js          # Redis 连接管理
├── queue/
│   ├── taskModel.js      # 任务模型和状态定义
│   ├── taskQueue.js      # 任务队列核心逻辑
│   └── callbackHandler.js # 回调处理器
├── api/
│   └── server.js         # API 服务 (端口 3000)
├── worker/
│   ├── index.js           # 任务处理器
│   └── taskProcessor.js  # 任务类型注册与执行
└── monitor/
    └── server.js         # WebSocket 监控服务 (端口 3002)
```

## 核心功能

### 1. 任务队列
- 基于 Redis 实现分布式任务队列
- 支持任务优先级排序
- 任务状态跟踪
- 实时日志记录

### 2. API 接口
- **POST /api/tasks** - 提交任务
- **GET /api/tasks/:taskId** - 查询任务状态
- **GET /api/tasks/:taskId/logs** - 查询任务日志
- **GET /api/tasks/pending** - 获取待处理任务列表
- **GET /api/tasks/dead-letter** - 获取死信队列任务
- **POST /api/tasks/:taskId/requeue** - 重新入队死信任务
- **GET /api/stats** - 获取队列统计

### 3. WebSocket 实时监控
- 实时任务状态推送
- 实时日志推送
- 支持按任务订阅
- 支持全局订阅

### 4. 失败处理机制
- 自动重试（可配置重试次数）
- 死信队列
- 回调通知（任务完成/失败/死信）
- 死信任务重新入队

## 安装和运行

### 环境要求
- Node.js 18+
- Redis 6+

### 安装依赖

```bash
npm install
```

### 配置

复制 `.env.example` 到 `.env` 并根据需要修改配置：

```bash
cp .env.example .env
```

### 启动服务

#### 方式一：分别启动

```bash
# 启动 API 服务
npm run start:api

# 启动 Worker 服务
npm run start:worker

# 启动监控服务
npm run start:monitor
```

#### 方式二：同时启动所有服务

```bash
npm run start:all
```

## API 使用示例

### 提交任务

```bash
curl -X POST http://localhost:3000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "type": "example",
    "payload": {"data": "test"},
    "priority": 5,
    "callbackUrl": "http://example.com/callback"
  }'
```

### 查询任务状态

```bash
curl http://localhost:3000/api/tasks/{taskId}
```

### 获取队列统计

```bash
curl http://localhost:3000/api/stats
```

## WebSocket 使用

### 连接

```javascript
const ws = new WebSocket('ws://localhost:3002');
```

### 订阅消息类型

- `connected` - 连接成功
- `status` - 任务状态变更
- `log` - 任务日志
- `subscribed` - 订阅成功

### 客户端操作

```javascript
// 订阅所有任务
ws.send(JSON.stringify({ action: 'subscribe_all' }));

// 订阅特定任务
ws.send(JSON.stringify({ action: 'subscribe_task', taskId: 'task-id' }));

// 取消订阅特定任务
ws.send(JSON.stringify({ action: 'unsubscribe_task', taskId: 'task-id' }));
```

## 任务类型扩展

在 `src/worker/taskProcessor.js` 中注册自定义任务处理器：

```javascript
const { registerTaskHandler } = require('./taskProcessor');

registerTaskHandler('my_task_type', async (task, utils) => {
  // 记录日志
  await utils.log('info', '开始处理任务');
  
  // 更新进度
  await utils.updateProgress(50);
  
  // 返回结果
  return { result: 'success' };
});
```

## 运行测试

```bash
# 运行单元测试
npm test

# 测试 WebSocket 客户端
node tests/websocket-client.js
```

## 任务状态

| 状态 | 说明 |
|--------|------|
| pending | 待处理 |
| processing | 处理中 |
| completed | 已完成 |
| failed | 失败（将重试） |
| retrying | 重试中 |
| dead_letter | 死信队列 |

## 配置项

| 变量 | 默认值 | 说明 |
|--------|---------|------|
| REDIS_HOST | localhost | Redis 主机 |
| REDIS_PORT | 6379 | Redis 端口 |
| API_PORT | 3000 | API 服务端口 |
| WS_PORT | 3002 | WebSocket 端口 |
| TASK_MAX_RETRIES | 3 | 最大重试次数 |
| TASK_RETRY_DELAY | 5000 | 重试延迟（毫秒） |
