# Binance 現貨的 SBE 行情

自訂 MD worker 的完整例子（E24-10、[PROTOCOL §13](../../../docs/PROTOCOL.md#13-md-worker-的實作契約e24)）：以 Binance 的 [SBE Market Data Streams](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md) 取代一般的 WS。商品與事件跟內建的一樣，策略只要在 feed 寫上 `source`，程式不用改。

| topic | stream | 說明 |
|---|---|---|
| `trade` | `<symbol>@trade` | 每筆成交，`exch_ts_ns` 是成交時間 |
| `bestquote` | `<symbol>@bestBidAsk` | 帶 `exch_ts_ns`，一般 WS 的 bookTicker 沒有。交易所忙的時候會略過舊的報價，只送最新的 |
| `orderbook_delta` | `<symbol>@depth` | 每 10 ms 一則，快照來自 REST 的 `/api/v3/depth` |

其他 topic（`aggtrade`、`kline_*`、`ticker`）沒有 SBE stream，回 `REJECTED`；同一個 session 裡不寫 `source` 就用內建的。

## 需要什麼

- 一把 **Ed25519** 的 API key，不需要任何權限。SBE 只收這一種；key 放在連線的 `X-MBX-APIKEY`，不簽章，所以用不到私鑰（[官方文件](https://developers.binance.com/en/docs/products/spot/sbe-market-data-streams)）。寫在 `params.api_key`。**`params` 是明文**，看得到 session 的人都看得到，所以替它另開一把沒有交易權限的 key。有設 IP 白名單的話，要包含 MD 主機。
- MD 主機連得到 `stream-sbe.binance.com:9443` 與 `api.binance.com:443`，而且那個 MD instance 已[開啟自訂 MD](../../../docs/operations.md#開啟自訂-md)。

## 使用

```sh
cd examples/md/binance-sbe
CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags '-X main.release=v1' -o binance-sbe .
mftiko-pack -kind md.conn -bin ./binance-sbe -name binance-sbe -repo registry:5000/desk/binance-sbe -tag v1
```

```yaml
sources:
  - name: sbe
    repository: registry:5000/desk/binance-sbe
    ref: v1
    params: {api_key: "…"}
feeds:
  - {feed: trade.Binance_Spot_BTCUSDT, md_instance: dev, source: sbe}
  - {feed: orderbook_delta.Binance_Spot_BTCUSDT, md_instance: dev, source: sbe}
```

`params` 除了 `api_key` 都可省略，寫錯名字會被拒絕：

| 名稱 | 預設 | 說明 |
|---|---|---|
| `api_key` | 必填 | Ed25519 的 API key |
| `ws_url` | `wss://stream-sbe.binance.com:9443/ws` | API key 會送到這裡，所以只收 `wss://`；`ws://` 只能是本機 |
| `rest_url` | `https://api.binance.com` | 深度快照，不帶 key |
| `depth` | 1000 | 快照每邊幾檔，最多 5000。1000 檔是權重 50 |
| `max_age_s` | 82800 | 連線用多久就換新的。交易所在 24 小時整斷線 |
| `overlap_s` | 60 | 換連線時，舊的最多多留多久 |

一條連線最多 1024 個 feed，超過的回 `REJECTED`。

## 換連線

連線到了 `max_age_s`，或收到 `serverShutdown`，就先接一條新的並訂好全部的 stream，再逐一把 feed 換過去：

1. 新連線的事件先留著，舊連線照常發。
2. 舊連線發到新連線的第一筆之前（以成交編號或 `updateId` 判斷），就換手。新連線留著的事件接著發，已經發過的略過。
3. book 從舊連線的狀態接著用，不必再拿快照。
4. 太安靜、等不到重疊的 feed，在 `overlap_s` 之後換過去。

所以計畫內的換線不漏也不重複，tape 沒有 `gaps`。舊連線先斷掉的話，對得上的照樣接，其餘的如實記一段 gap，book 重新拿快照。

## 測試

```sh
go vet ./... && go test -race ./...
```

- `sbe/`：測試向量由另一支程式照 Binance 的 `stream_1_0.xml` 編碼，不是用這裡的位移。
- `worker_test.go`：對一個假的交易所跑，兩條連線的延遲不同。逐則比對成交編號、報價與每一刻的 book；`TestTrouble` 隨機斷線、預告關機、漏掉深度更新、改 feed 清單。
- `conformance_test.go`：編好的執行檔通過 `mftiko-conformance -plane md` 的每一項，包含 `reconnect`。

**沒有對真的 Binance 跑過**，那需要一把 key。第一次接上時請確認這幾件官方文件沒有寫明、這裡照一般 WS 的行為假設的事：

- 不帶 stream 名稱連 `/ws` 之後再 `SUBSCRIBE` 可以用。
- `serverShutdown` 與訂閱的回應沒有外層的包裝。
- 成交編號在同一個商品上連續。不連續時只記一則 warn log，不影響發佈。

有 key 的話，直接對交易所跑 conformance：

```sh
go build -o /tmp/binance-sbe . && go tool mftiko-conformance -plane md -params "$(cat params.json)" -- /tmp/binance-sbe
```

`params.json` 是 `{"api_key":"…"}`。`halt`、`relist` 由測試自己的商品表觸發，不影響交易所。

## 搬成自己的 repo

這是獨立的 Go module，只用 mftiko 的公開套件（`sdk/md`、`sdk/book`、`contract`）；它的路徑不在 mftiko 底下，所以 import `internal/` 會編不過。整個目錄搬走，把 `go.mod` 的 `replace` 換成 mftiko 的版本就可以。留在這裡的時候，mftiko 的相依套件升版後要在這個目錄也跑一次 `go mod tidy`。
