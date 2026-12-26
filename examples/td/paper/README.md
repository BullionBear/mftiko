# 用 Go 寫的 TD worker，交易所是模擬的

依 [PROTOCOL §14](../../../docs/PROTOCOL.md#14-td-worker-的實作契約草案e24) 寫成，只用 `contract` 底下的套件。交易所在同一個行程裡，不連任何地方，所以也能在沒有測試網的商品上試策略。

| 檔案 | 內容 |
|---|---|
| `venue.go` | 模擬交易所。要接真的，換掉這個檔案：`place`、`cancel`、`query`、`connect`、`snapshot`、`trades` |
| `account.go` | 每個 TD worker 都要做的事：冪等、本地拒絕、去重、結果不明、recon、`td.evt` 的 `seq` |
| `symbols.go` | 向 SYM 問商品 |
| `main.go` | C4、NATS、`params` |

## `params`

```json
{"state": "/var/lib/mftiko/td-agent/paper-main.json", "prices": {"Binance_Perp_BTCUSDT": 60000}, "walk": 5}
```

- `state`（必填）是帳號存放的檔案，絕對路徑，跑 worker 的使用者要寫得進去。帳號在檔案裡，worker 重啟之後單與持倉都還在，跟真的交易所一樣。
- `prices`（必填）是這個交易所有哪些商品、從什麼價格開始。之後以 `state` 裡的為準。
- `walk` 是每秒價格上下移動的幅度，預設 0，不動。`asset`（`USDT`）、`cash`（10000）是起始餘額，`latency_ms`（5）是每個請求的延遲。

**價格是自己走的，跟行情無關**：TD worker 的 NATS 憑證讀不到行情。單碰到價格就整筆成交，沒有深度、手續費與保證金；損益照 linear 合約算。它能驗證策略的下單流程，不能評估策略的績效。

## conformance

```sh
go build -o /tmp/paper ./examples/td/paper
go run ./cmd/mftiko-conformance -plane td -symbol Paper_Perp_BTCUSDT -tick 0.1 -step 0.001 \
    -qty 0.002 -price 90 -cross 101 \
    -params '{"state": "/tmp/paper.json", "prices": {"Paper_Perp_BTCUSDT": 100}}' \
    -disrupt 'touch /tmp/paper.json.down' -restore 'rm /tmp/paper.json.down' \
    -lose 'echo $CLIENT_ORDER_ID > /tmp/paper.json.lose' -- /tmp/paper
```

每一項都是 `pass`、exit 0 才算通過。`.down` 與 `.lose` 是這個模擬交易所自己的約定：`.down` 存在時私有連線斷著，`.lose` 裡列到的單，交易所收下但不回答。

## 上線

```sh
mftiko-pack -kind td.account -bin /tmp/paper -name paper-td -repo registry:5000/desk/paper-td -tag v1
mftiko account create -name paper-main -kind Paper -exchange paper -exch-account-uid paper-main \
    -key-type hmac -key-file any.txt -secret-file any.txt \
    -worker registry:5000/desk/paper-td:v1 -worker-params paper.json
```

憑證必填但這個範例不看。TD instance 要先[開啟自訂 TD](../../../docs/operations.md#開啟自訂-td)。
