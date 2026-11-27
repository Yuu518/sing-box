### Structure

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

### Fields

#### outbounds

List of outbound tags to test.

When no known healthy outbound supports a network (TCP or UDP), the group can try an untested outbound that supports it. During a test run, the group waits for a candidate's pending test before switching to it. Once all eligible outbounds have failed, the group keeps its current selection until an outbound becomes available.

When TCP connections through an outbound fail for 3 different destinations within 10 seconds, the group marks it unavailable and switches immediately instead of waiting for its health check. The health check result then decides whether the outbound is restored. Within 10 seconds after a health check started by such failures finds the outbound working, further failures are left to the next health check instead. A failed UDP connection only starts a health check, because the check itself uses TCP.

#### providers

List of [Provider](/configuration/provider) tags to test.

#### exclude

Exclude regular expression to filter `providers` nodes.

#### include

Include regular expression to filter `providers` nodes.

#### use_all_providers

Whether to use all providers for testing. `false` will be used if empty.

#### url

The URL to test. `https://www.gstatic.com/generate_204` will be used if empty.

#### interval

The test interval. `3m` will be used if empty.

#### tolerance

The test tolerance in milliseconds. `50` will be used if empty.

#### idle_timeout

The idle timeout. `30m` will be used if empty.

#### interrupt_exist_connections

When the selection changes for TCP or UDP, close inbound connections using the previous outbound for that network. The default is `false`.

Internal connections on the previous outbound for that network are always closed. Switching between nested groups preserves existing connections when both groups use the same underlying outbound for that network.

When another outbound uses this group as its `detour`, the relevant network is the one used to reach the proxy server. For example, switching only the UDP selection preserves a TCP connection to the proxy. A multiplexed transport such as sing-mux or AnyTLS uses an internal connection to the proxy. Closing that connection interrupts all streams that share it.

#### fallback

Fallback mode settings.

##### enabled

Enable fallback mode. Disabled by default.

When enabled, outbounds are selected in the order listed in `outbounds` instead of by lowest delay, falling back to subsequent outbounds when earlier ones become unavailable and switching back as soon as a higher-priority outbound recovers.

##### max_delay

Maximum acceptable delay when fallback mode is enabled. No limit if empty.

The group prefers the first available outbound within the limit. If all available outbounds exceed the limit, it prefers the one with the lowest delay.

While the current outbound is healthy, two consecutive measurements must support a change driven by delay. For example, with a limit of `100ms`, alternating measurements of `99ms` and `101ms` on the primary keep the current selection when the backup stays below the limit. Initial selection and failover from an unavailable outbound use the first available result.
