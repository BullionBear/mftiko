# MD feed 路徑驗收

E4 的驗收（#6；E4-09 BinanceUM、E4-10 Binance 現貨、E4-11 Bybit／OKX）。需求項目手寫（E13 之前），對交易所的 testnet 跑四條：

1. `md.v1.f` 收到事件，同一個 feed 上 `seq` 連續。
2. 晚加入：先訂 `md.v1.f`，再向 `md.v1.view` 拿當時的 book 或 tape，之後只套用較新的 seq。
3. 連線斷掉再接上，`conn_epoch` 加一。
4. 換掉 md-agent 的行程，websocket 不斷，事件繼續來。

`accept.sh` 驅動這組環境，`mftiko-md-accept` 負責檢查。每個子指令在檢查失敗時以 1 結束。

## 需要的東西

- Docker、Go 1.26+。shim 只能在 Linux 上跑，所以 md-agent、shim、conn worker 都在 `runner` 容器裡執行（`accept.sh up` 會建出 `bin/linux/`）。macOS 也可以用。
- 能連到交易所的 testnet。行情是公開資料，不需要 API key。

這組 compose 是獨立的專案（`mftiko-accept`），唯一對外的 port 是端到端驗收的 API（`127.0.0.1:18080`，見最後一節），不會和 `deploy/dev` 或機器上其他服務衝突。紀錄寫在 `deploy/accept/data/work/`（gitignore）。

## 環境

```sh
make accept-up        # 等於 deploy/accept/accept.sh up
```

`up` 會依序：建 Linux binary、`mftiko-nats-dev` 產生 NATS 憑證、起 PostgreSQL／NATS／registry、套 migration（`mftiko-migrate up`，從空資料庫開始，紀錄在 `schema_migrations`；不再讀 `accept_migrations`。已經被舊的 `accept.sh` 套過的開發庫要先依 [docs/operations.md](../../docs/operations.md) 補記 0001–0005）、`mftiko-store roles -apply`（照 `deployment.json` 建每個行程在 Postgres 的角色與權限，與部署相同；密碼在 `data/work/pg/`）、`creds`（觀察端用的、可收發所有 subject 的 NATS 使用者；SYM 不用它，用 `mftiko-nats-dev` 發的 `creds/sym-dev.creds`，E12-D079）、啟動 `mftiko-sym`，最後要 SYM 立刻刷新並印出商品。可以重跑。

`up` 也會用 `mftiko-pack` 把剛建好的 `mftiko-md-conn`、`mftiko-td-account` 推到 compose 裡的 registry，tag 是 `latest`（`registry:5000/bullionbear/mftiko-md-conn`、`…/mftiko-td-account`）。md-agent、td-agent 跟正式環境一樣以 `-registry` 從 `latest` 拉（E12-02），不用 `-conn`、`-account`；artifact 解在 `/var/md/data`、`/var/td/data` 底下，worker 的執行檔是 `…/artifacts/<digest>/rootfs/bin/worker`。`conns`、`td conns` 以 worker 環境裡的 `MFTIKO_PLANE` 找進程，不看執行檔名稱。改了 conn 或 account 的程式碼就重跑 `up`：新的 `latest` 只影響之後 spawn 的 worker，跑著的不換（P9）。

```
... refreshed map[BinanceUM/Future:4 BinanceUM/Perp:924] ... failed map[]
... BinanceUM_Perp_BTCUSDT uid=... exch=BTCUSDT status=SYMBOL_STATUS_TRADABLE price_tick=0.1
```

換交易所時設定 `ACCEPT_VENUE`、`ACCEPT_SYM_FEEDS`（conn worker 會載入該 venue 的每一個 category，所以要全部列出）、`ACCEPT_TICKER`，並在 `endpoints/ws.json`、`endpoints/rest.json` 加上那個 venue 的 testnet 位址。目前列了驗證過的 BinanceUM（E4-09）、Binance 現貨（E4-10）、Bybit testnet 與 OKX demo（E4-11）。`rest.json` 給 SnapshotREST 的快照用（`md-agent -rest-endpoints`）：testnet 的串流必須搭配 testnet 的快照，正式站的 update id 對不上。

Binance 現貨：

```sh
ACCEPT_VENUE=Binance ACCEPT_SYM_FEEDS=Binance/Spot ACCEPT_TICKER=Binance_Spot_BTCUSDT make accept-up
```

現貨只有一條 route（`default`），`aggtrade` 與 `orderbook_delta` 會放在同一個 conn（`md/Binance/default/0`）上，所以第 3 條切一次就會讓兩個 feed 一起進到下一個 epoch。tick 是 0.01，2048 tick 的窗大約只有最佳價上下 20 USD。

Bybit linear 與 OKX USDT 本位永續（E4-11）可以在同一組環境一起跑：

```sh
ACCEPT_VENUE=Bybit ACCEPT_TICKER=Bybit_Perp_BTCUSDT \
ACCEPT_SYM_FEEDS=Bybit/Spot,Bybit/Perp,Bybit/Future,Okx/Spot,Okx/Perp,Okx/Future,Okx/Inverse make accept-up
deploy/accept/accept.sh refresh -venue Okx -ticker Okx_Perp_BTCUSDT
```

這兩家的簿是 SnapshotStream：訂閱後的第一則就是全本，不打 depth REST，所以不需要 `rest.json`。兩家都有 `trade` topic。Bybit 走 `linear` route，OKX 走 `public` route（位址是 `wss://wspap.okx.com:8443`，即 demo，不需要額外的 header）。Bybit testnet 的 `orderbook.50` 很稀疏，50 檔分散在最佳價上下大約 2000 USD，落在窗內（±204.8 USD）的只有十幾檔，這是 E04-D031 的結果。

以下以 BinanceUM 為例。`A=deploy/accept/accept.sh`。trade 類用 `aggtrade`，它在 `market` route；BinanceUM 的 `trade` 在 `public` route，與 `orderbook_delta` 同一條 conn（E03-D004）。

## 1. 收到事件，seq 連續

```sh
$A bg watch watch -out /work/watch.jsonl     # 訂 md.v1.f.dev.>，每則寫進 watch.jsonl
$A agent                                     # log: data/work/agent-1.log
$A demand put s1 aggtrade.BinanceUM_Perp_BTCUSDT
$A demand put s1 orderbook_delta.BinanceUM_Perp_BTCUSDT
$A acks                                      # 兩筆 ENTRY_STATE_READY，各自的 subject 與 worker
tail data/work/watch.log
```

通過的條件：兩個 subject 都出現 `first epoch=1 seq=1`；`orderbook_delta` 的第一則是 `reset=true`（快照）；`SUMMARY` 一直是 `gaps=0 dups=0`；book 的 `resets` 只有 1（沒有因為斷號而重抓）。每一則 payload 的 `uid` 必須是 SYM 活躍表上該 ticker 的 uid，0 或對不上就失敗（E08-D065）。

## 2. 晚加入

```sh
$A late -feed orderbook_delta.BinanceUM_Perp_BTCUSDT -follow 15s
$A late -feed aggtrade.BinanceUM_Perp_BTCUSDT -follow 10s
```

`late` 會先訂 `md.v1.f` 並 flush，再問 `md.v1.view`：

- book：從 `BookSnapshot` 的 `(epoch, S)` 開始，丟掉 ≤ S 的 live，第一則套用的必須是 S+1。用 `sdk/book` 折（tick 從 SYM 取），跟完一段之後再問一次 `md.v1.view`，在同一個 cursor 上逐檔比對。
- tape：往回分頁讀到 `-since`，印出 gap，從 `TapePage.head` 接上 live（E04-D037）。

通過的條件：`gaps=0`；book 的比對結果是 `differing within 1024 ticks of the best: 0`。離最佳價較遠的檔（窗的外半）若有差異，只印出、不算失敗。這是 E04-D031 的結果：一檔在晚加入者的快照當下落在窗外，或曾經在窗外被丟掉，在它下一筆更新之前晚加入者都不會知道它；worker 的環則還留著那一格。book 快照、tape 的每一則、以及之後的 live `md.f`，`uid` 都必須是 SYM 上這個 feed 的 uid（E08-D065）。

## 3. 斷線再接上

```sh
$A conns                                     # 每個 conn worker：key、pid、連到交易所的 socket
$A cut -conn md/BinanceUM/public/0
$A cut -conn md/BinanceUM/market/0
$A conns                                     # 同一個 pid，新的 socket
grep -v SUMMARY data/work/watch.log | tail
$A late -feed aggtrade.BinanceUM_Perp_BTCUSDT -follow 5s
```

`cut` 從行程外面用 `pidfd_getfd` 取出 worker 連到交易所的 socket，再呼叫 `shutdown`。對 worker 來說跟交易所主動斷線一樣，行程本身不受影響。

通過的條件：watch 印出 `new epoch: (1,n) -> (2,1)`，book 那一則是 `reset=true`；另一個 conn 上的 feed 不受影響；tape 有一個 `tape gap`，其中的 `last (1,n)` 與 `first (2,1)` 吻合；`conns` 顯示同一個 pid。

## 4. 換掉 md-agent

```sh
$A conns
$A stop-agent                                # SIGTERM
$A ps                                        # shim 被 init 收養，conn worker（/var/md/data/…/rootfs/bin/worker）還在
$A agent                                     # log: data/work/agent-2.log
grep "shims adopted" data/work/agent-2.log   # adopted=2 unreachable=0
$A conns                                     # pid 與 socket 都沒變
$A acks                                      # incarnation 不變
```

通過的條件：整段期間 watch 沒有 gap，`conn_epoch` 不變。

## 收尾與紀錄

```sh
$A stop watch                                # 印出最後的 SUMMARY；有 gap 或 dup 時以 1 結束
make accept-down                             # 停掉並刪除 volume；data/work 留著
```

紀錄：`data/work/watch.log`、`watch.jsonl`（每一則 md.v1.f 的 `(epoch, seq)`）、`agent-*.log`、`sym.log`，以及上面各個指令的輸出。新的一輪要乾淨的紀錄時，先清空 `data/work/`。E4-09 的紀錄在 #193，E4-10 在 #195，E4-11 則在這張票的 PR。

# TD 交易路徑驗收

E6 的驗收（#8；E6-12 BinanceUM，E6-13、E6-14 補 Bybit、OKX）。用同一組環境（先 `make accept-up`），需求項目與帳號手寫（E13、E10 之前），對 testnet 跑四條：

1. 下單、撤單、`BatchCancel` 都通，`td.evt` 收到對應的 `OrderUpdate`、`Fill`。
2. 拔掉私有連線：進 `DEGRADED`、新單 102、撤單照常；重連後收到 `Recon(RECONNECT)`。
3. 換掉 td-agent 的行程，account worker 不停，私有連線不斷。
4. 帳號切到雙向持倉，worker 以 `hedge_mode` 起不來（`REJECTED`，不重拉）。

`accept.sh td ...` 在 runner 裡執行 `mftiko-td-accept`。每個子指令在檢查失敗時以 1 結束；`submit`、`cancel`、`batch` 在 TD 本地拒絕時也是 1，並印出 code。

## 需要的東西

- testnet 的 API key。憑證寫成 `mftiko-seal` 的 JSON（`{"key_type", "key", "secret"}`），放在 `data/work/`（gitignore），權限 0600。BinanceUM 的 adapter 只用 ed25519 簽名：`key_type` 是 `ed25519`，`secret` 是 PEM 私鑰的內容。
- 帳號是單向持倉、沒有掛單與持倉。`td mode` 讀或切換持倉模式，只對 testnet 的 host。

## 環境

```sh
A=deploy/accept/accept.sh
$A td-up                                     # TD instance（td1）的 seal key
docker compose -f deploy/accept/compose.yaml exec -T runner sh -c \
  '/mftiko/mftiko-td-accept account -instance td1 -api-id 1 -kind BinanceUM -seal-key /work/td-seal.key < /work/binanceum.creds.json'
$A td mode -creds /work/binanceum.creds.json # {"dualSidePosition":false}
$A td-bg td-watch watch -api-id 1 -out /work/td-watch.jsonl
$A td-agent                                  # log: data/work/td-agent-1.log
$A td demand put s1 1
$A td acks                                   # ENTRY_STATE_READY，worker account/1
```

td-agent 用 `endpoints/rest.json` 的 BinanceUM testnet REST host；交易 websocket（`testnet.binancefuture.com/ws-fapi`）與私有連線（`stream.binancefuture.com/private/ws`）由它推得。worker 的 log 在 runner 的 `/var/td/log/td/`。

## 1. 下單、撤單、BatchCancel

```sh
$A td submit -api-id 1 -side buy -type limit -qty 0.002 -price <遠低於市價>   # 印出 cid
$A td view -api-id 1 recon
$A td cancel -api-id 1 -cid <cid>
$A td submit ... ; $A td submit ...                                           # 兩張
$A td batch -api-id 1 -cid <cid2>,<cid3>
$A td submit -api-id 1 -side buy -type market -qty 0.002                      # Fill
$A td submit -api-id 1 -side sell -type market -qty 0.002 -reduce-only        # 平倉
```

通過的條件：每張單在 `td-watch.log` 依序有 `PENDING_NEW SUBMITTED`、`ACCEPTED`、`CANCEL_REQUESTED`、`CANCELLED`；batch 的兩張各自 `CANCELLED`；市價單有 `Fill`、`PositionUpdate`，平倉後持倉是 0。

## 2. 拔掉私有連線

worker 約一秒內就重連，所以切斷、送新單、撤單要在同一個 shell 裡接著做：

```sh
docker compose -f deploy/accept/compose.yaml exec -T runner sh -c '
T=/mftiko/mftiko-td-accept
$T cut -instance td1 -host stream.binancefuture.com
$T view -instance td1 -api-id 1 recon | head -1
$T submit -instance td1 -api-id 1 -side buy -type limit -qty 0.002 -price <價>
$T cancel -instance td1 -api-id 1 -cid <掛著的 cid>'
```

`cut` 從行程外面用 `pidfd_getfd` 關掉 worker 連到該 host 的 socket；REST 與交易 websocket 在別的位址，不受影響。

通過的條件：`view` 是 `ACCOUNT_STATE_DEGRADED`；新單回 `102 account is degraded`；撤單 `accepted`、之後 `CANCELLED`；接著 `td-watch.log` 有 `Recon RECON_REASON_RECONNECT`，`view` 回到 `READY`；`td conns` 是同一個 pid、新的 stream socket。

## 3. 換掉 td-agent

```sh
$A td conns                                  # pid 與 socket
$A stop-td-agent
$A ps                                        # shim 被 init 收養，account worker（/var/td/data/…/rootfs/bin/worker）還在
$A td submit ... ; $A td cancel ...          # 沒有 agent 時 td.order 照常
$A td-agent                                  # log: data/work/td-agent-2.log
grep "shims adopted" data/work/td-agent-2.log  # adopted=1 unreachable=0
$A td acks; $A td conns                      # incarnation、pid、socket 都不變
```

通過的條件：沒有新的 spawn；`td-watch.log` 沒有新的 `Recon`。

## 4. 雙向持倉

worker 只在 Start 檢查持倉模式（E06-D016），所以切換後讓它重拉：

```sh
$A td mode -creds /work/binanceum.creds.json -dual true
docker compose -f deploy/accept/compose.yaml exec -T runner sh -c 'kill -9 $(pgrep -f "^/var/td/data/artifacts/.*/rootfs/bin/worker")'
$A td acks                                   # ENTRY_STATE_REJECTED reason:"hedge_mode"，下一個 incarnation
$A ps                                        # 沒有 /var/td/data 底下的 bin/worker：不重拉（E06-D008）
```

還原：`td mode ... -dual false`，`td demand del s1 1`，等過 linger（5 秒），再 `td demand put s1 1`，ack 回到 `READY`。

## 收尾與紀錄

```sh
$A stop td-watch                             # SUMMARY；有 gap 或 dup 時以 1 結束
$A stop-td-agent
```

紀錄：`data/work/td-watch.log`、`td-watch.jsonl`（每一則 td.evt）、`td-agent-*.log`，以及上面各個指令的輸出。E6-12 的紀錄在它的 PR。

## Binance 現貨（E6-13）

SYM 要服務現貨的表，所以從 `up` 起換 venue；帳號的 kind 是 `Binance`：

```sh
ACCEPT_VENUE=Binance ACCEPT_SYM_FEEDS=Binance/Spot ACCEPT_TICKER=Binance_Spot_BTCUSDT $A up
$A td-up
docker compose -f deploy/accept/compose.yaml exec -T runner sh -c \
  '/mftiko/mftiko-td-accept account -instance td1 -api-id 1 -kind Binance -seal-key /work/td-seal.key < /work/binance.creds.json'
```

和 UM 不同的地方：

- 下單與私有事件在同一條交易連線（`ws-api.testnet.binance.vision`）。`td conns` 只有它和 REST host 的 socket，沒有 `stream.testnet.binance.vision`。
- 第 2 條切的是交易連線：`cut -host ws-api.testnet.binance.vision`。斷線期間撤單改走 REST。
- 現貨沒有批次撤單（`CancelBatch` 是 1），`batch` 在本地回 `106 batch cancel is not available`（E06-D025），改用單筆 `cancel`。
- `submit` 加 `-ticker Binance_Spot_BTCUSDT`；沒有 `-reduce-only`，買多少賣回多少。限價要在 `PERCENT_PRICE_BY_SIDE` 之內（買單不低於均價的 0.5 倍）。
- 沒有持倉模式，不跑第 4 條。

## Bybit 與 OKX（E6-14）

兩家是統一帳戶，worker 載入 venue 的每個 category，所以 SYM 要服務兩家的每張表。Bybit 的 Inverse、Option 與 OKX 的 Option 沒有公開清單，`refresh` 會說那幾張失敗，不影響 worker。兩個帳號放在同一個 TD instance，api_id 分開：

```sh
F=Bybit/Spot,Bybit/Perp,Bybit/Inverse,Bybit/Future,Bybit/Option,Okx/Spot,Okx/Perp,Okx/Inverse,Okx/Future,Okx/Option
ACCEPT_VENUE=Bybit ACCEPT_SYM_FEEDS=$F ACCEPT_TICKER=Bybit_Perp_BTCUSDT $A up
$A refresh -venue Okx -ticker Okx_Perp_BTCUSDT
$A td-up
docker compose -f deploy/accept/compose.yaml exec -T runner sh -c \
  '/mftiko/mftiko-td-accept account -instance td1 -api-id 1 -kind Bybit -seal-key /work/td-seal.key < /work/bybit.creds.json'
docker compose -f deploy/accept/compose.yaml exec -T runner sh -c \
  '/mftiko/mftiko-td-accept account -instance td1 -api-id 2 -kind Okx -seal-key /work/td-seal.key < /work/okx.creds.json'
```

一次跑一家：`td-bg td-watch watch -api-id N`、`td demand put s1 N`，指令都帶 `-api-id N` 與 `-ticker`。憑證都是 `key_type` `hmac`；OKX 另有 `passphrase`。

- Bybit 由 `rest.json` 的 `api-testnet.bybit.com` 選 testnet。OKX 沒有 testnet host：`td-agent` 帶 `-simulated`，走 demo trading（header `x-simulated-trading: 1`、`wspap.okx.com:8443`）。
- OKX 的 API key 若有 IP 白名單，要加上跑這套環境的出口 IP（否則 `50110`）。demo 帳號要是 `acctLv` 2 以上才能交易 SWAP（否則下單 `51010`）；這只能在 OKX 網站或 app 切換，`td mode -venue Okx` 讀得到 `acctLv`。
- 數量都是平台單位。OKX SWAP 一張是 0.01 BTC：`-qty 0.01` 送出 `sz 1`，`Fill` 與 `PositionUpdate` 也是 BTC，不是張數。
- 第 2 條：
  - Bybit 的 `/v5/private` 與 `/v5/trade` 是同一個位址，`cut -host stream-testnet.bybit.com` 兩條都會斷。用 `td conns` 看 fd，`-fd` 一次切一條：只切交易連線不進 `DEGRADED`、沒有 recon（E06-D014）；切私有連線才是第 2 條。
  - OKX 下單撤單走 REST。`wspap.okx.com` 與 REST 的 keep-alive 可能是同一個位址，`cut` 會一起斷，斷線那一刻送出的撤單沒有回答。過了有效期（5 秒加 1 秒誤差）worker 查到單還在，發 `CANCEL_REJECTED` code 120，再撤一次即可（E06-D010）。
- 第 4 條：
  - OKX：`td mode -venue Okx -creds /work/okx.creds.json -dual true`，`posMode` 是整個帳號的。
  - Bybit：v5 讀不到持倉模式，worker 只從 `positionIdx` 1、2 的掛單或持倉看出雙向（E06-D017），所以切換之外還要有一張單。範圍是整個帳號：在別的商品上也算。

    ```sh
    $A td mode -venue Bybit -creds /work/bybit.creds.json -dual true -symbol ETHUSDT
    $A td mode -venue Bybit -creds /work/bybit.creds.json -symbol ETHUSDT -hedge-order 1700 -qty 0.01
    # kill worker → REJECTED hedge_mode
    $A td mode -venue Bybit -creds /work/bybit.creds.json -symbol ETHUSDT -cancel-all
    $A td mode -venue Bybit -creds /work/bybit.creds.json -symbol ETHUSDT -dual false
    ```

    只切換、沒有任何單或持倉時，worker 照樣起得來；之後不帶 `positionIdx` 的單由交易所拒絕。

# 端到端驗收

E10 的驗收（#12；E10-19，#324）。所有操作只經過 `mftiko-api`：建帳號、部署 session、看狀態與 log 的位置、結束，以及異常流程。controller、三個平面的 agent、兩個 API 副本都在同一組環境裡跑，對 BinanceUM testnet。

`accept.sh e2e ...` 在 runner 裡執行 `mftiko-api-accept`，透過 API 的 Go client（`contract/gen/api/v1`）操作兩個副本。每個流程最後都會到 Postgres 的 `audit` 逐一比對：這個流程送出的每個請求（以回應的 `X-Request-Id` 為準）都要有一列，method、path、status 與使用者都對得上。任何一項檢查失敗就以 1 結束。

## 需要的東西

- 前兩節的環境與 BinanceUM 的憑證（`data/work/binanceum.creds.json`）。帳號是單向持倉，沒有掛單。
- Node 22 以上（`make web` 建 console）。Playwright 的 smoke 另需 `cd web && npx playwright install chromium`。

## 環境

```sh
A=deploy/accept/accept.sh
$A e2e-up
```

`e2e-up` 先做 `up`（會重建 runner，裡面的行程都會停掉），再依序：`make web`；`mftiko-pack` 把 `examples/strategies/hello` 與 `examples/strategies/chatter` 推到 compose 裡的 registry（`registry:5000/strategies/hello:accept`、`registry:5000/strategies/chatter:accept`）；`td-up`；`mftiko-api-accept setup`；接著啟動還沒在跑的 md-agent、td-agent、controller、`sts1`、`sts2` 與 API 副本 a、b。可以重跑。

部署是 `deployment.json`，有兩個 region：`accept` 放 controller、`dev`（MD）、`td1`（TD）、`sts1`；`accept2` 只放 `sts2`。控制平面只有一個 Postgres（E25-D001）。`setup` 寫在 `data/work/e2e/`：兩個副本的 API 設定（`api-a.json` 在 :8080、`api-b.json` 在 :8081，只差 port）、token（`token`）、cookie 金鑰、帳號金鑰（`account-keys`，E21-D020），以及 session log 的 token（`log-token`）與它的 SHA-256（`log-token.sha256`）。保留期設成 1 分鐘，`unavailable_after` 5 秒。

session log（E14）：兩個副本帶 `-log-token /work/e2e/log-token`。`sts1`、`sts2` 共用 runner 的網路，log 端點分別聽 `127.0.0.1:7442`、`127.0.0.1:7443`，`-log-advertise` 相同，只拿到 `log-token.sha256`。兩者的 worker 輸出都設成 64 KiB 輪替、保留 3 份（`-log-max-bytes 65536 -log-keep 3`），`cli logs` 才看得到輪替。

副本 a 也服務 console，對外是 `http://127.0.0.1:18080`（`ACCEPT_API_PORT`），以使用者 `accept`、`data/work/e2e/password` 裡的密碼登入（E26-D001；`e2e-up` 以 `mftiko-user` 建立）。CLI 與驅動程式用 `data/work/e2e/token`。API 啟動時會打開 `web/build` 並一直持有，所以重新 `make web` 之後要 `$A stop-api a && $A api a`。

行程的 log 都在 `data/work/e2e/`：`controller-<n>.log`、`sts1-<n>.log`、`sts2-<n>.log`、`api-a-<n>.log`、`api-b-<n>.log`。STS worker 的 log 在 runner 的 `/var/sts/<instance>/log/sts/`。

## 一次跑完

```sh
$A e2e-all
```

依序跑下面每一條（含「CLI」一節），遇到失敗就停。controller 與 Postgres 的停止、啟動由 `e2e-all` 處理。

## 主流程

```sh
$A e2e main
```

1. `GET /auth/me`、`/account-kinds`（BinanceUM 是 supported）。
2. `POST /accounts` 建 BinanceUM 帳號。建立 session 時 API 以控制平面 `/td/td1/pubkey` 的公鑰封裝憑證；這把公鑰由 td-agent 發布，不在 API 設定裡。
3. 確認 `hello` 有 `accept` 這個 tag，`POST /sessions` 部署到 `sts1`：feed `orderbook_delta.BinanceUM_Perp_BTCUSDT`（`dev`），帳號以 algo_id 1 綁定，params 讓 hello 在最佳買價下方 2000 掛一張 0.002 的買單。
4. 等到 `phase` 是 `running`，feed 與帳號的依賴都是 `ready`，provider 分別是 `dev` 與 `td1`（「TD 帳號 READY」）。
5. `logs` 的主機就是 runner，stdout、stderr 在那裡，檔案 0640、目錄 0750。等到 stderr 出現 hello 的 `OnRecon` 與那張單的 `ORDER_STATUS_CANCELLED`：MD、TD、STS 整條路徑都通了。
6. `POST /sessions/{id}/end`，等到 `done`（reason `ended_by_spec`）。此時 log 還在（E10-D016）。
7. 等 W5 刪掉 spec（`GET` 回 404），再等 STS agent 把 stdout、stderr 清掉。
8. 帳號的 `referenced_by` 是空的，帶 `revision` 刪除。
9. `audit` 比對。

可以用 `-creds`、`-kind`、`-ticker`、`-offset`、`-qty`、`-algo` 換帳號或參數；`-deleted-within`（預設 4 分鐘）是第 7 步的上限。

## 異常流程

```sh
$A e2e ticker      # 未知的 ticker
$A e2e invalid     # 不合法的 spec
$A e2e replicas    # 兩個副本併發
```

- `ticker`：feed 是 `orderbook_delta.BinanceUM_Perp_NOSUCHUSDT`，API 照收（不查 SYM，E02-D002）。MD 回 `REJECTED`（`not listed`），controller 以 `deps_failed` 結束，terminal 的 status 帶一個 `dependency` condition，reason 與 ack 相同，message 是那個 feed。依賴列表仍顯示 `rejected`。之後 `DELETE` 立即刪除，另一個副本回 404。
- `invalid`：八種不合法的 spec（不存在的 STS instance、別的平面的 instance、未設定的策略、feed 放在 TD instance、algo_id 1024、不存在的帳號、params 不是物件、多了 `selectors`），每一個都是 400 `validation_failed`，`errors[].path` 指到那個欄位。前後兩個副本列出的 session 相同。
- `replicas`：同一把 `Idempotency-Key` 同時向兩個副本各送 4 次，只得到一個 session；8 把不同的 key 得到 8 個不同的 id。兩個副本都列得出全部 9 個。在一個副本結束，另一個副本看得到 `desired_state` 是 `ended`，最後都 terminal 並刪除。

controller 不在：

```sh
$A stop-controller
$A e2e absent create
$A controller
$A e2e absent resume
```

`create`：兩個副本都回報 `controller_absent`，API 仍然寫得進 spec；另一個副本讀到它，`controller_absent` 為 true，沒有 assignment、沒有 status。`resume`：controller 回來之後 `controller_absent` 變回 false，同一個 session 被指派、`running`，再結束、刪除。

Postgres 斷線：

```sh
$A e2e store before
docker compose -f deploy/accept/compose.yaml stop postgres
$A e2e store down
docker compose -f deploy/accept/compose.yaml up -d --wait postgres
$A e2e store up
```

`before`：`sts2` 上跑一個 session。`down`：兩個副本都還在，`/readyz` 是 503，`unavailable_regions` 是兩個 region，session 列表也一樣；那個 session 與任何建立都回 503 `region_unavailable`；worker 照跑。這一步不比對 `audit`：稽核表在同一個 Postgres 裡，斷線時寫不進去。`up`：`unavailable_regions` 清空，session 仍是 `running`，結束、刪除。斷線若久到 lease 過期，controller 與 agent 會退出（E13-D015），要再啟動（`e2e-all` 會做）。

## CLI（E11-09）

```sh
$A e2e cli main
$A e2e cli faults
$A e2e cli inputs
$A e2e cli logs
$A e2e cli store before   # 之後照「Postgres 斷線」停 postgres
$A e2e cli store down     # 再啟動 postgres
$A e2e cli store up
```

同樣的流程，唯一的 client 換成 `mftiko` CLI（E11-D038）。`mftiko-api-accept cli` 在 runner 裡開一個 reverse proxy 接到副本 a，CLI 的 context 指到 proxy。CLI 送出的每一個請求（分頁、SSE、重試）都由 proxy 記下 `X-Request-Id`，最後照樣和 `audit` 逐一比對。每次執行都用新的 `HOME`，先 `mftiko login`（token 從 stdin），之後不設 `MFTIKO_TOKEN`。token 或憑證出現在 CLI 的任何輸出裡就失敗。

- `main`：`version`、`whoami`、`account-kind list`、`strategy list registry:5000/strategies/hello`、`instance list`，然後：
  1. `account create`：憑證寫成 0600 的 `-key-file`、`-secret-file`。
  2. 從 YAML 檔 `session create --wait running`。
  3. `session show`：兩個依賴都是 `ready`，provider 是 `dev` 與 `td1`；表格印出 log 路徑，主機上的檔案權限正確，stderr 有 hello 的 `OnRecon` 與 `ORDER_STATUS_CANCELLED`。`session logs --stream stdout` 印出的位元組與那個檔案相同。
  4. `session end --wait --yes`：exit 0，`done`、`ended_by_spec`。
  5. `record list -session-id`、`record show`。
  6. `session delete --yes`：之後 `session show` exit 12，record 變成 `closed`。
  7. `account delete --yes`：之後 `account show` exit 12。
- `faults`：每一項都比對 exit code 與 stderr 上的 `<名稱> (<號碼>)`（E11-D007）。

  | 情境 | 結果 |
  |---|---|
  | `0755` | exit 1，指出檔案行號，不送請求 |
  | 非 TTY 沒有 `--yes` | exit 1 |
  | 錯的 `MFTIKO_TOKEN` | exit 11；audit 那列沒有使用者 |
  | 不存在的 session | exit 12 |
  | `algo_ids: [1024]` | exit 10，`file:9:15 /accounts/0/algo_ids` |
  | 同帳號同 algo 的第二個 session | exit 16 |
  | 刪除被引用的帳號 | exit 15 |
  | 刪除未結束的 session | exit 14 |

  最後清掉 session 與帳號。
- `inputs`（E15-07）：上傳的目錄經 CLI 交給 session。
  1. 在 runner 寫一個目錄：1 MiB 隨機的 `model.pt`、`sub/meta.json`，以及指向 `model.pt` 的 symlink `latest.pt`。用 `/mftiko/mftiko-pack data` 推到 `registry:5000/data/accept-model:accept`，stdout 是 digest。
  2. input 的 repository 是 `registry:5000/private/accept-model`（不在 `allow`）：exit 10，stderr 指到 `/inputs/0/repository`。
  3. hello（沒有 params）帶 input `model`，`session create --wait running`。`session show` 的 spec 列出這個 input。
  4. `sts1` 的 `/var/sts/sts1/data/sessions/<id>/inputs/model/` 裡，檔案內容與推上去的相同，檔案 0444、目錄 0555，`latest.pt` 仍是指向 `model.pt` 的 symlink。
  5. `session end --wait --yes`（`done`、`ended_by_spec`），`session delete --yes`。

  `-pack`、`-sts-data` 可以改 `mftiko-pack` 與 `sts1` 的 `-data` 的路徑。
- `logs`（E14-08）：用 `chatter`（`examples/strategies/chatter`，以固定速率印編號行），都在 `sts1`。
  1. 印 5000 行（stdout 約 500 KB，每 10 行一行也印到 stderr）。輪替之後主機上留 3 個檔。`session logs --stream stdout`、`--stream stderr` 印出的位元組，與主機上的檔由舊到新接起來相同；`--tail 100` 是最後 100 行。`session export-logs -o` 的 `stdout.log`、`stderr.log` 也相同，`manifest.json` 的大小與 sha256 對得上；同一個 `-o` 再匯出一次 exit 1。
  2. 直接問 `127.0.0.1:7442`：沒帶 token、token 錯都是 401，對的是 200。`sts1` 的命令列只有 token 的 SHA-256。
  3. 每秒 50 行，`session logs -f`。讀到 100 行之後重啟 `sts1`（SIGTERM，再以同樣的命令列與環境啟動，log 在 `data/work/e2e/sts1-restart-<UTC>.log`），等它重新選上、再讀 100 行，然後 `session end --wait`。`-f` 自己以 exit 0 結束，印出的行號連續，沒有缺、沒有重複，也沒有 gap。
  4. 每秒 5000 行，同樣的步驟。重啟之前 `-f` 跟得上，連續讀過好幾次輪替；重啟期間的輸出已經被輪替掉，stderr 印 `mftiko: some output was rotated out`，之後從較新的行接著印，行號只增不減，沒有重複。
  5. 每個 session 結束後刪除。

  `-log-addr`、`-log-token` 可以改 `sts1` 的端點與 token 檔。
- `region`：
  - `before`：在 `sts2` 以 `--wait running` 建一個 session。
  - `down`：`session show` 與在 `sts2` 建立都是 exit 17；`session list` exit 0，stderr 警告 `accept2`。
  - `up`：`end --wait`、`delete`。

`e2e-all` 也會跑這五條。

## console smoke

```sh
$A console-smoke
```

在這台機器上用 Playwright（`web/e2e/smoke.spec.ts`）從 console 走一次主流程：登入、建帳號（`binanceum.creds.json`）、在精靈裡部署 hello（feed、帳號、algo_id 2）、詳細頁看到 `running`、兩個依賴 `ready`、log 的主機與路徑；Logs 區塊打開 Follow，切到 stderr 看到 hello 的 `OnRecon`，再切回 stdout，Download 拿到 gzip；結束後看到 `done` 與 `ended_by_spec`，Logs 區塊顯示「已結束」，刪除帳號、登出。環境變數 `MFTIKO_E2E_URL`、`MFTIKO_E2E_USER`、`MFTIKO_E2E_PASSWORD`、`MFTIKO_E2E_CREDS` 可以改目標與檔案。失敗時的 trace 在 `web/test-results/`。

## 收尾與紀錄

```sh
$A stop-api a; $A stop-api b; $A stop-controller; $A stop-sts-agent sts1; $A stop-sts-agent sts2
make accept-down
```

紀錄：每個 `e2e` 子指令的輸出、`data/work/e2e/*.log`，以及 console smoke 的輸出。E10-19 的紀錄在它的 PR。運維的說明（log 的位置、權限、輪替、保留期）在 [docs/operations.md](../../docs/operations.md)。

# PMS 對接驗收

E21-09（#521，E21-D083–E21-D087）。一個模擬的 PMS（`mftiko-pms-sim`）只用 API、SYM 與自己的交易所 key，建出 testnet 帳號的訂單與成交歷史，再對照策略記下的 cloid 檢查歸屬。

```sh
A=deploy/accept/accept.sh
$A e2e-up            # 環境同端到端驗收；up 也簽 /work/pms.creds（只能 publish sym）
$A pms
```

**它會永久退役 `sts2`。** 要在其他 flow 之後跑；之後要再跑 region 的 flow 或再跑一次 `pms`，先 `$A down` 再 `$A e2e-up`。

`pms` 依序：

1. `e2e pms before`：同一把 BinanceUM key 登記成兩個 `api_id`，`exch_account_uid` 都是 `accept-pms`。以 `pmsprobe` 建四個 session：
   - **exit**（A1，algo 1）：A1 在這個商品的第一筆單。策略在 `Submit` 之後 5 毫秒就結束，交易所回來時沒有人訂 `td.evt`。stderr 沒有任何成交行。
   - **run**（A2，algo 2）：市價買、reduce-only 市價賣，之後一直跑。
   - **never**（A1，algo 4）：帶一個 100,001 個空檔的 input，STS 以 `artifact_unsafe_layer` 結束，incarnation 0，沒有 `last_exit`。
   - **retired**（A1，algo 3，在 `sts2`）：買、賣。
2. 停掉 `sts2` 的 agent。
3. `e2e pms retire`：經 API 退役 `sts2`，等 session 紀錄出現 `sts_retired_at`。再建 **after**（A1，algo 3，在 `sts1`）。
4. `e2e pms check`：用自己的 key 下一張 reduce-only 市價賣單（manual），再跑 `mftiko-pms-sim`。它只拿到 token（環境變數）、`/work/pms.creds` 與憑證檔，報告寫在 `data/work/e2e/pms-report.json`。最多重試 2 分鐘等交易所的歷史跟上。通過後把 run 與 after 結束掉。

檢查的項目：

- 兩個 `api_id` 在同一組。
- 區間：run 開著；exit 止於 `last_exit`；never 是空的；retired 止於 `sts_retired_at`；after 開著。
- 每張 probe 的單與它的成交都歸到下單的 session，after 的單不歸 retired；manual 不歸任何 session；沒有 ambiguous。
- exit 的單：scope 的 `since` 不晚於它的 cloid 時間，成交讀得到，而且成交時間在 session 的 `last_exit` 之後。偶爾交易所成交得比 session 結束還快，就再跑一次（先 `down`、`e2e-up`）。

單獨跑 PMS：

```sh
docker compose -f deploy/accept/compose.yaml exec -T runner sh -c 'MFTIKO_TOKEN=$(cat /work/e2e/token) /mftiko/mftiko-pms-sim \
  -api http://127.0.0.1:8080 -nats nats://nats:4222 -nats-creds /work/pms.creds \
  -key binance/accept-pms=/work/binanceum.creds.json -rest BinanceUM=https://testnet.binancefuture.com'
```

# SYM gRPC 驗收

E22-08（#555）。外部客戶端經 gRPC 讀 SYM（契約 S，E22-D007）。`up` 起的 SYM 已經開著 gRPC：runner 裡 h2c 的 `:7450`，token 檔是 `data/work/sym/grpc-tokens`（名字 `accept`），token 本身在 `data/work/sym/token`，第一次 `up` 產生後保留。比這張票早的 `up` 起的 SYM 沒開 gRPC，先 `down` 再 `up`。

```sh
deploy/accept/accept.sh up
deploy/accept/accept.sh sym-grpc
```

grpcurl 在另一個容器（compose 的 `grpcurl`，`tools` profile，`up` 不起它），經 compose 網路連 `runner:7450`，跟外面的客戶端一樣。RPC 用掛進去的 `contract/proto`，不靠 reflection，所以「沒帶 token」是 `SymService` 本身拒絕的。依序：

1. 帶 token：reflection 的 `list` 有 `mftiko.sym.v1.SymService`；`grpc.health.v1.Health/Check` 是 `SERVING`。
2. `Get` `ACCEPT_TICKER`，拿到 uid 與交易所拼法；`GetByUid` 回同一個 ticker；`Reverse` 回同一個 uid；`List` 該 venue 與 category，`limit` 2 是兩列；`Revisions` 有這個 venue。
3. 沒帶 token、帶錯的 token：`Get` 與 reflection 都是 `Unauthenticated`。
4. `WatchChanges`（`venue` 過濾）先收到 snapshot。把 ticker 在 `symbol_active` 改成 `UNKNOWN`（不碰 revision，不會通知），再 `refresh`：SYM 把狀態寫回，commit 該表的下一個 revision，串流要收到那張表的 `changed`。沒有變化的 refresh 不前進 revision，所以要先改一列。串流 30 秒後以 `DeadlineExceeded` 結束，是預期的。

通過時最後一行是 `sym-grpc: every check passed`。串流的輸出在 `data/work/sym/watch.out`，SYM 的 access log（每個 RPC 一行，`name` 是 `accept`）在 `data/work/sym.log`。

從主機另外試一個客戶端，在同一個網路上（例如 Python grpcio，E22-08 的紀錄在 #555）：

```sh
docker run --rm --network mftiko-accept_default -v "$PWD/contract/proto:/proto:ro" \
  -v "$PWD/deploy/accept/data/work/sym/token:/token:ro" python:3.12-slim sh -c '
pip install -q grpcio==1.71.0 grpcio-tools==1.71.0 && mkdir /gen &&
python -m grpc_tools.protoc -I/proto --python_out=/gen --grpc_python_out=/gen mftiko/sym/v1/sym.proto mftiko/sym/v1/service.proto &&
cd /gen && python -c "
import grpc
from mftiko.sym.v1 import service_pb2_grpc, sym_pb2
stub = service_pb2_grpc.SymServiceStub(grpc.insecure_channel(\"runner:7450\"))
print(stub.Get(sym_pb2.GetRequest(universal_ticker=\"BinanceUM_Perp_BTCUSDT\"),
               metadata=[(\"authorization\", \"Bearer \" + open(\"/token\").read().strip())]).info)"'
```
