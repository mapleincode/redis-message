# Redis-Message

基于 Redis 实现的消息队列库，支持普通消费、顺序消费、自动 ACK 等多种消费模式。

## 特性

- 基于 Redis List 实现消息队列
- 支持普通消费和顺序消费模式
- 支持自动 ACK 模式
- 消息消费失败自动重试，可配置最大重试次数
- 消费超时自动检测与修复
- 分布式锁保证多进程安全
- 支持批量消息获取与确认

## Install

```bash
npm install wm-redis-message --save
```

## Usage

```javascript
const Redis = require('ioredis');
const { RedisMessage } = require('wm-redis-message');

const redisMessage = new RedisMessage({
    topic: 'order',
    messageType: 'create',
    redis: new Redis({ host: 'localhost', port: 6379 }),

    // 工厂函数：返回从数据源拉取消息的异步函数
    // 每条消息格式 { id, data, msgType }，id 为递增的唯一标识（用于记录 offset）
    fetchMessage({ topic, messageType }) {
        return async function () {
            const rows = await loadFromDB(topic, messageType); // 自行实现
            return rows.map(r => ({ id: r.id, data: r.payload, msgType: messageType }));
        };
    },

    // 拉取完成后回调（如持久化 offset）
    afterFetchMessage({ topic, messageType }) {
        return async function ({ offset, noChange }) {
            if (!noChange) await saveOffset(topic, messageType, offset);
        };
    },

    // 超过最大重试次数的失败消息处理
    dealFailedMessage({ topic, messageType }) {
        return async function (messageId, detail) {
            console.error(`message failed: ${messageId}`, detail);
        };
    },
});

// 批量获取消息，返回 [{ messageId, msgType, data }, ...]
const messages = await redisMessage.getMessages(10);

for (const msg of messages) {
    try {
        await handle(msg.data);
    } catch (err) {
        // 单条失败确认：ackItem 支持 { messageId | id, success }
        // 注意：item.success 与 allSuccess 取“或”，失败确认需把第二个参数传 false
        await redisMessage.ackMessages([{ messageId: msg.messageId, success: false }], false);
        continue;
    }
}

// 批量成功确认
const messageIds = messages.map(m => m.messageId);
await redisMessage.ackMessages(messageIds, true);
```

## Options

| 参数名                 | 说明                                       | 默认值   |
| ---------------------- | ------------------------------------------ | -------- |
| topic                  | 主题标识，用于生成 Redis key 前缀           | **必填** |
| messageType            | 消息类型标识                               | **必填** |
| redis                  | ioredis 实例                               | **必填** |
| fetchMessage           | 从数据源拉取消息的工厂函数                 | 返回空数组 |
| afterFetchMessage      | 拉取消息后的回调工厂函数                   | debug 输出 |
| dealFailedMessage      | 处理超过最大重试次数的消息的工厂函数       | debug + warn |
| handleFailedMessage    | dealFailedMessage 的别名                   | -        |
| dealTimeoutMessage     | 处理超时消息的工厂函数                     | 空函数   |
| keyHeader              | Redis key 前缀                             | `msg_`   |
| maxAckTimeout          | 消费超时时间，单位 ms                      | `60000`  |
| eachMessageCount       | 每次拉取消息的数量                         | `200`    |
| minRedisMessageCount   | Redis 队列维持的最小消息数量               | `200`    |
| maxRetryTimes          | 消息消费最大失败重试次数                   | `5`      |
| lockExpireTime         | 分布式锁超时时间，单位 s                   | `60`     |
| autoAck                | 是否启用自动 ACK 模式                      | `false`  |
| orderConsumption       | 是否启用顺序消费模式                       | `false`  |
| logger                 | 自定义 logger 函数（需包含 warn/error/info）| pino     |
| recordFailedMessage    | 是否记录失败的消息                         | `true`   |

### 回调函数说明

三个核心回调函数均为工厂函数，接收 `{ topic, messageType }` 参数，返回具体的异步函数：

```js
const {
    topic,
    messageType,
    redis,
    keyHeader = 'msg_',
    maxAckTimeout = 60 * 1000,     // 消费超时时间 (ms)
    eachMessageCount = 200,         // 每次拉取消息数量
    minRedisMessageCount = 200,     // Redis 队列最少保持数量
    maxRetryTimes = 5,              // 最大失败重试次数
    lockExpireTime = 60,            // 锁超时时间 (s)
    recordFailedMessage = true,     // 是否记录失败消息
    orderConsumption = false,       // 是否顺序消费
    autoAck = false,                // 是否自动 ACK

    // 从数据源拉取新消息
    fetchMessage = function (options) {
        // const { topic, messageType } = options;
        return async function () {
            return [];
        }
    },

    // 拉取消息后的回调
    afterFetchMessage = function (options) {
        // const { topic, messageType } = options;
        return async function (data = {}) {
            const { offset } = data;
            debug(`message has been offset to :${offset}`);
        }
    },

    // 处理超过最大重试次数的失败消息
    dealFailedMessage = function (options) {
        // const { topic, messageType } = options;
        return async function (messageId, detail) {
            debug(`messageId: ${messageId} has been error acks`);
            console.log(`message failed!! id: ${messageId} data: ${JSON.stringify(detail)}`);
        }
    }
} = options;
```

## API

### 消费相关

- `getMessages(size)` - 批量获取消息，返回 `[{ messageId, msgType, data }, ...]`；队列不足时自动触发 `fetchMessage` 拉取
- `getOneMessage()` - 获取单条消息，返回 `{ messageId, msgType, data }` 或 `null`
- `ackMessages(messageIds, allSuccess = true)` - 确认消息消费结果：
  - `messageIds` 支持单个 id 字符串、id 数组、`ackItem` 数组（`{ messageId | id, success? }`）；
  - `ackItem.success` 与 `allSuccess` 取“或”，**失败确认请把 `allSuccess` 传 `false`**；
  - 顺序消费模式下直接传布尔值：`ackMessages(true / false)` 确认本批次整体成功 / 失败；
  - 失败消息自动重试（重新入队），超过 `maxRetryTimes` 后交给 `dealFailedMessage` 处理。
- `isOrderConsumption()` - 查询是否为顺序消费模式

### 管理相关

- `checkExpireMessage(sleepStatus)` - 检查并修复异常消息（缺失 / 消费超时），建议定时调用
- `__messageUnconsumed()` - 获取待消费消息列表
- `__messageConsuming()` - 获取正在消费中的消息映射

## 消费模式说明

### 普通消费模式（默认）

消息按 FIFO 顺序从队列右侧推入、左侧弹出，消费失败后重新推入队列尾部。

### 顺序消费模式

设置 `orderConsumption: true` 开启。消费失败后消息推入队列头部，保证消息按原始顺序被重试消费。需要显式调用 `ackMessages(true/false)` 确认。

### 自动 ACK 模式

设置 `autoAck: true` 开启。消息获取后自动确认，不进行失败重试。

## 注意事项

- **分布式锁（安全修复后行为）**：内部拉取 / 检查 / 顺序消费锁基于 [wm-redis-locks](https://github.com/mapleincode/redis-lock)：`SET NX EX` 单命令原子加锁，锁值为 UUID 持有者标识，释放 / 续期经 Lua 比对持有者，不会误删或续期其他进程的锁；竞争失败时还会为历史遗留的无过期时间锁补设 TTL，防止永久锁。`lockExpireTime` 应大于单次拉取 / 检查的最长耗时。
- **v1.5.0 修复**：修正 `fetchMultiMessage` 批量取消息时 messageId 与消息体的索引对应错误，避免 ACK 错 id 导致消息丢失；升级前若出现消息“神秘消失 / 重复消费”，请升级到 >= 1.5.0。
- `fetchMessage` 返回的每条消息需包含 `{ id, data, msgType }`，`id` 应为递增数值（内部以 `id + 1` 记录 offset）。
- 消费超时（`maxAckTimeout`）的消息会被 `checkExpireMessage` 修复重新入队，业务处理需保证幂等。
- 多进程 / 多实例可共用同一 `topic + messageType` 并行消费（自动 ACK / 普通模式）；顺序消费模式同一时刻仅一个实例持有消费锁。

## License

ISC

