# TheOne Portable · 话题路由拆分验证

基线为 [YunongDai2005/dsh-theone v0.4.7](https://github.com/YunongDai2005/dsh-theone/tree/5c96ea442c80f80958da60ed6efddeee5aa6882c)。上游 MIT 许可和版权声明在 LICENSE 中。此项目是单独的工程验证，未向上游提交，不代表上游发行版。

## 直接运行

从仓库根目录执行下列命令。使用 Node.js 24（验证版本 24.24.0），不需要 npm install、DeepSeek Harness、模型密钥或网络。

```sh
cd research/theone-portable
node demo.js
node --test tests/*.test.js
```

无 shell 通配符支持时运行 npm test，或在该目录运行 node --test。SQLite 可能提示实验状态。演示使用临时目录，结束后清理。有 npm 时可用 npm run demo。demo.js 的行程回调、独立 Node 子进程和算式固定回复都是测试替身。主会话的五句话分别进入行程、代码、插问、原代码、原行程。相同话题复用同一 thread，代码子进程每次新建，收到的历史来自本地 SQLite。

## 研究入口

- [多话题回放](bench/README.md) 包含离线规则基线、可选的 Bedrock 真实推理和逐轮评分。

- [bridge.js](bridge.js) 连接分类、前台焦点、会话历史和执行后端。
- [tests/bridge.test.js](tests/bridge.test.js) 包含 17 项新增测试。其余 10 个测试文件来自上游，共 81 项。初次离线验证记录见 [TESTS.txt](TESTS.txt)。
- [extract.mjs](extract.mjs) 生成 src 下的模块及上游测试。重建会覆盖生成文件，长期保留的适配修改应写入提取脚本或独立模块。

## 怎样接一个真实后端

bridge.js 的 Bridge 构造参数如下。测试中有可执行例子。

- dir 由服务端配置。scope 由登录态和权限系统提供 [tenantId, userId, spaceId]。不同作用域使用不同 SQLite 文件。不要信任客户端自报身份或目录。一个作用域只创建一个实例，多个设备共用它。此模型默认隔离群内不同成员的私有记忆，不会自动建立共享空间。
- complete 可选。异步函数接收 {system, payload, think, signal}，返回一个原始 JSON 对象。第一个参数是上游提示词，payload 是路由视图，think 表示复判。模型端须禁用工具并避免保存混合上下文。省略后用规则路由。测试使用预设答案，未测真实语义准确率。
- search 可选。接收 query, limit, signal，返回本作用域内相关的 workingSessionId 数组。此处只使用 HistoryCatalog.candidates，不启动 DSH 历史扫描器。未接入外部检索时仍有本地词项匹配。
- select(ctx) 由本地可信策略返回 {name, run}。run(request, signal) 返回文本。request 提供 id、thread、topic、text、history、summary、refs、tools。history 只含本话题最近六轮，refs 只在允许时给出被引用话题的摘要，工具列表恒为空。name 是固定后端标识。真正接入时由服务端限制可选后端、账号、工具和数据出口，不要依靠模型遵守空数组。
- 支持持久线程的 Agent 可将 thread 映射到自己的会话 ID。在远端已有历史时只发送增量，避免二次拼接。无状态 Agent 收到本轮文字、精选历史和带来源的只读引用。不要在两个不同的 Agent 之间共享一个原生 session ID。按 topicId 保存权威任务进度，另存 (scope,topicId,agentId,accountId) 到远端线程的映射。
- receive({id,text,replyTo?,signal?})。同一作用域内 id 应全局唯一，建议用渠道和上游事件号组合。前台回复 ID 为 r/<消息 id>。correct(id, target) 撤回旧路由相关的学习投影、移除本地错配问答并转移焦点，不会在新后端自动重做，也不能撤销外部副作用。
- close() 仅在等待所有请求完成后调用。数据库含明文，请只用合成样本。

## 复现拆分

extract.mjs 从固定提交读取源码，使用上游安装的 TypeScript 5.9.3 转译。首次重建时在仓库根目录运行 `npm ci --ignore-scripts`，并确保本地 Git 历史包含基线提交。然后从本目录运行以下命令。若将项目复制到其他位置，使用 `node extract.mjs /path/to/dsh-theone` 指定仓库。常规运行无需重建。

```sh
node extract.mjs
node --test tests/*.test.js
```

manifest.json 记录源文件及输出 SHA-256。22 个模块中只在 llm-router 和 model-json 中去掉 SessionId 品牌包装，在 analysis-budget 中用运行时对象直接作 WeakMap 键。十份上游测试仅转译，没有改断言。重建脚本不删除旧文件。bridge.js、demo.js、tests/bridge.test.js 为新增文件。

## 明确的边界

这是 Node 运行时脱离 DSH 的子集验证，保留了上游部分宿主接口形状。未移植 src/index.ts 编排全集、DSH 的 Worker 或客户端。没有真实账号、权限系统、第三方调用、工具审批、并行后台运行、云同步、自动历史导入、自动卡片调度或生产级重试。卡片提取和后台队列在测试中分别验证，未串成常驻服务。默认缺少模型时采用规则，冲突时暂停。显式引用无效、模型输出无效或复判失败时优先停止。和上游自动消歧、失败回退、分页补查等行为存在差异。

本地的 claim 能约束重复投递，不能提供跨进程恰好一次的外部执行保证。转录表、学习表和外部结果不在同一个事务，崩溃恢复仍需实现。纠错无法清除下游自行记住的内容。完整日志、topic 描述和模型的最近消息都在同一信任域内使用，private 标志只对跨话题引用做限制。真机试验先用纯读后端和专用测试账号。
