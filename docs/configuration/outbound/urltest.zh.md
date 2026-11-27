### 结构

```json
{
  "type": "urltest",
  "tag": "auto",
  
  "outbounds": [
    "proxy-a",
    "proxy-b",
    "proxy-c"
  ],
  "providers": [
    "provider-a",
    "provider-b",
  ],
  "exclude": "",
  "include": "",
  "use_all_providers": false,
  "url": "",
  "interval": "",
  "tolerance": 50,
  "idle_timeout": "",
  "interrupt_exist_connections": false,
  "fallback": {
    "enabled": false,
    "max_delay": ""
  }
}
```

### 字段

#### outbounds

用于测试的出站标签列表。

TCP 或 UDP 没有可用的测速结果时，组可以尝试支持该协议且尚未测速的出站。批量测速期间，候选出站还有测速在进行时，组会等它返回可用结果再切换。所有候选出站都已确认失败后，组保持当前选择，直到有出站恢复可用。

经某个出站的 TCP 连接在 10 秒内对 3 个不同目标失败时，组会将其标记为不可用并立即切换，不再等待健康检查完成。之后由健康检查结果决定是否恢复该出站。由连接失败触发的健康检查确认出站可用后 10 秒内，后续失败不再直接标记，改由下一次健康检查判断。由于健康检查本身使用 TCP，UDP 连接失败只会触发一次健康检查。

#### providers

用于测试的[订阅](/zh/configuration/provider)标签列表。

#### exclude

排除 `providers` 节点的正则表达式。

#### include

包含 `providers` 节点的正则表达式。

#### use_all_providers

是否使用所有提供者。默认使用 `false`。

#### url

用于测试的链接。默认使用 `https://www.gstatic.com/generate_204`。

#### interval

测试间隔。 默认使用 `3m`。

#### tolerance

以毫秒为单位的测试容差。 默认使用 `50`。

#### idle_timeout

空闲超时。默认使用 `30m`。

#### interrupt_exist_connections

TCP 或 UDP 切换出站时，中断该协议下通过原出站建立的入站连接。默认为 `false`。

该协议下通过原出站建立的内部连接始终会被中断。切换到另一个嵌套组时，如果该协议实际使用的节点相同，已有连接会保留。

其他出站将本组用作 `detour` 时，中断范围取决于它连接代理服务器所用的协议。例如，只切换 UDP 节点会保留通往代理服务器的 TCP 连接。sing-mux 和 AnyTLS 等复用传输使用内部连接，关闭一条这样的连接会中断共用它的所有业务流。

#### fallback

故障转移（fallback）模式配置。

##### enabled

启用故障转移模式。默认关闭。

开启后将按 `outbounds` 列表顺序优先选择首个可用出站，当前出站不可用时自动按顺序切换至后续出站，高优先级出站恢复后自动切回。

##### max_delay

开启故障转移模式后可接受的最大延迟，留空时不限制。

优先选择列表中首个延迟未超过上限的可用出站。如果所有可用出站均超过上限，则优先选择延迟最低的出站。

当前出站可用时，由延迟变化引起的切换需要连续两次测速支持。例如，上限为 `100ms`、备用出站持续低于上限时，主出站在 `99ms` 和 `101ms` 之间交替不会触发来回切换。首次选路和当前出站失效后的切换可直接使用首个可用结果。
