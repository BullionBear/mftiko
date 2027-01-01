# 運維：主機、log 與保留期

這份是參考。要處理告警或做常見的操作，從 [runbook.md](runbook.md) 開始（E12-D059）。

依 [DECISIONS.md](DECISIONS.md) E10-D014–E10-D017、E10-D021、E10-D022、E10-D080–E10-D083 與 [PROTOCOL.md](PROTOCOL.md) §4.5 S4、§3.2 W5（E10-19，#324）。STS session 的 stdout、stderr 用 `mftiko session logs` 與 `mftiko session export-logs` 讀（E14-D031–E14-D035）。shim log、MD、TD 仍在主機上讀檔（E10-D015）。

## log 在哪裡

每個 worker 的 stdout、stderr 由它的 shim 寫檔，放在該 agent 的 `-work-dir`（以下寫作 `${WORK_DIR}`）底下：

| 檔案 | 內容 |
|---|---|
| `${WORK_DIR}/log/{plane}/{h}.stdout` | worker 的 stdout |
| `${WORK_DIR}/log/{plane}/{h}.stderr` | worker 的 stderr，Go SDK 的 log 也在這裡 |
| `${WORK_DIR}/log/{plane}/{h}.shim.log` | shim 自己的 log（PROTOCOL §4.6） |

- `{plane}` 是 `sts`、`md`、`td`。`h` 是 worker key 的雜湊（`state.WorkerHash`），STS 的 worker key 是 `sts/<session_id>`。
- 檔案依 worker key 累積，不依 incarnation：重啟後的 worker 接著寫同一組檔案，開頭有一行 `[mftiko-shim] <時間> worker <key> incarnation <n>`。
- **session 的 log 不用自己算。** console 的 session 詳細頁與 `GET /api/v1/sessions/{id}` 的 `logs` 列出主機（agent 的 `os.Hostname()`）與 stdout、stderr 的完整路徑，來自該 STS agent 的 `AgentRecord` 裡的 `host`、`work_dir`（E10-D014）。agent 不在時顯示最後已知的值並加註；`AgentRecord` 沒有 `host`（E10-13 之前的 agent）時不顯示。STS 的 stdout、stderr 也可直接用 `mftiko session logs <id>` 與 `mftiko session export-logs <id>` 讀（旗標見 `mftiko help session`）。
- shim 寫檔跟不上（暫存超過 2 MiB）或寫入失敗（磁碟滿）時，丟掉的輸出會留一行 `[mftiko-shim] N bytes of stdout lost here: …`。worker 不會因為輸出而阻塞。

## 權限

| | 模式 | 說明 |
|---|---|---|
| `${WORK_DIR}/log/{plane}/` | `0750` | agent 與 shim 啟動時，不是 0750 才 chmod 成 0750；目錄上已有的 setgid 保留（E10-D015、E10-D022、E16-D036） |
| stdout、stderr、`.shim.log` | `0640` | 新檔建立後 chmod，不受 umask 影響（E10-D021）；已存在的舊檔不改（E10-D022） |

讓運維不必 sudo 就能讀：部署時把 `${WORK_DIR}/log` 的 group 設成運維的 group `mftiko-ops`（E12-D005），並加上 setgid（`chgrp mftiko-ops ${WORK_DIR}/log && chmod 2750 ${WORK_DIR}/log`）。之後建立的 `{plane}` 目錄與檔案都沿用這個 group。worker 與 agent 本身不需要這個 group。只有 `log/` 底下是給運維讀的；`${WORK_DIR}` 的其他東西（shim 的 socket、session 目錄等）不在這個約定裡。

## 主機上的使用者與檔案

依 [DECISIONS.md](DECISIONS.md) E12-D003–E12-D005（E12-01，#374）。

| 服務 | Unix 使用者 | 設定與祕密 | 狀態（`-work-dir`、`${DATA}`） |
|---|---|---|---|
| md-agent | `mftiko-md` | `/etc/mftiko/md-agent/` | `/var/lib/mftiko/md-agent/` |
| td-agent | `mftiko-td` | `/etc/mftiko/td-agent/` | `/var/lib/mftiko/td-agent/` |
| sts-agent | `mftiko-sts` | `/etc/mftiko/sts-agent/` | `/var/lib/mftiko/sts-agent/` |
| controller | `mftiko-controller` | `/etc/mftiko/controller/` | 無 |
| API | `mftiko-api` | `/etc/mftiko/api/` | 無 |
| SYM、md.fetch | `mftiko-sym` | `/etc/mftiko/sym/`、`/etc/mftiko/mdfetch/` | 無 |

- host binary 在 `/opt/mftiko/releases/<tag>/`，`/opt/mftiko/current` 指到現用的一版。安裝、換版與清理用 tarball 裡的 `bin/mftiko-release`（E12-D022–E12-D026，[release.md](release.md)）。
- shim 與 worker 沿用 agent 的使用者。TD 的 seal key 只有 `mftiko-td` 讀得到。
- `/etc/mftiko/<服務>/` 是 `root:<使用者>` 0750；設定檔 0640；祕密檔（NATS creds、signing key（含 md-agent 的 source signing key）、seal key、registry 的 config.json、API 的 `log-token`、SYM 的 `grpc-tokens`）0600，屬服務的使用者。STS 主機上只有 log token 的 SHA-256，放在 env（[session log 端點](#session-log-端點)）。
- Postgres 的 DSN 放在 `/etc/mftiko/<服務>/env`（0600，root），以 `EnvironmentFile=` 帶進 `MFTIKO_POSTGRES_DSN`（[Postgres 的角色與連線](#postgres-的角色與連線)）。不用 `LoadCredential=`：unit 停下時那個目錄會被刪，agent 停下後還在跑的 worker 就讀不到 creds 了。instance、registry、NATS 也在這份 env，見下方 systemd。
- 改祕密就改檔案，路徑不變，再重啟 unit。
- 同一個使用者底下，策略讀得到 sts-agent 的祕密檔與 shim 的環境，一期接受（E12-D004）。

## systemd

依 [DECISIONS.md](DECISIONS.md) E12-D016–E12-D021（E12-05，#378）。unit 檔在 `deploy/systemd/`，安裝時複製到 `/etc/systemd/system/`。打進發佈 tarball 是 E12-04（#377），這裡不打包。

| unit | Unix 使用者 | 停的方式 |
|---|---|---|
| `mftiko-md-agent.service` | `mftiko-md` | `KillMode=process`，`OOMPolicy=continue`，`TimeoutStopSec=30s` |
| `mftiko-td-agent.service` | `mftiko-td` | 同上 |
| `mftiko-sts-agent.service` | `mftiko-sts` | 同上 |
| `mftiko-latency-exporter.service` | `mftiko-sts` | 預設 `KillMode=control-group`。沒有子行程。見[延遲 exporter](#延遲-exporter) |
| `mftiko-controller.service` | `mftiko-controller` | 預設 `KillMode=control-group` |
| `mftiko-api.service` | `mftiko-api` | 預設 `KillMode=control-group`。console 是 `-web /opt/mftiko/current/web`，沒有另一個 unit |
| `mftiko-sym.service` | `mftiko-sym` | 預設 `KillMode=control-group` |
| `nats.service` | `nats` | 官方 binary `/usr/bin/nats-server -c /etc/nats/nats-server.conf` |

- Postgres 用發行版套件的 unit，不在這份清單。**控制面的狀態在裡面**，所以它停了，agent 就沒有 term（worker 照跑），API 也不能寫。md.fetch 沒有 unit：E12-05 的清單沒有它。
- NATS 的使用者是套件的預設使用者，要先存在。NATS 的儲存看它自己的設定檔。
- 不設 `LimitNOFILE=`、`Type=notify`、`PrivateTmp=`、`ExecStop=`。重啟是 `Restart=always`、`RestartSec=1s`、`StartLimitIntervalSec=0`（寫在 `[Unit]`），不照上游 unit 的重啟政策。
- NATS 一期不開 TLS（E12-D052），跨主機流量只走私有網路或 VPN。Postgres 見「Postgres 的角色與連線」。

**`systemctl kill` 會殺掉整個 cgroup。** `KillMode=process` 管的是 `systemctl stop` 與 `restart`：只對 agent 送訊號，shim 與 worker 留在同一個 cgroup，新的 agent 起來收養。`systemctl kill` 不看 `KillMode=`，預設對 cgroup 裡每一個行程送訊號，worker 會一起死。只停 agent 時用 `stop`、`restart`，或對 MainPID 送訊號。

agent 的 unit 另外：

- 沒有 `ExecStop=`。systemd 送 SIGTERM；`TimeoutStopSec=30s`，逾時的 SIGKILL 只打到 agent。
- 不開 `PrivateTmp=`、`ProtectSystem=`，也不用 `RuntimeDirectory=`。狀態目錄是 `StateDirectory=mftiko/<服務>`，即 `/var/lib/mftiko/<服務>`。`-work-dir` 與 `-data` 都是這個目錄。`${WORK_DIR}/log` 的 `mftiko-ops` 與 setgid 仍是安裝時做的，不是 unit 指令。
- binary 是 `/opt/mftiko/current/bin/…`，`-shim` 是 `/opt/mftiko/current/bin/mftiko-shim`。不帶 `-conn`、`-account`。
- `After=postgresql.service` 與 `After=nats.service` 只排順序，沒有 `Requires=`。Postgres 在別台主機或是容器時，agent 還是起得來。

同一份 unit 用在兩台主機。部署值放在 `/etc/mftiko/<服務>/env`（0600，root），unit 用 `${VAR}` 展開。沒有寫進 unit 的旗標（`MFTIKO_POSTGRES_DSN`、`NATS_URL`、`DATABASE_URL`、`MFTIKO_MAX_UNPACKED_BYTES`、`MFTIKO_MAX_UNPACKED_FILES`）由行程讀環境變數，變數名就是旗標原本的預設來源。

| 服務 | env 裡要有的 | 正式環境的值 |
|---|---|---|
| 三種 agent、controller | `MFTIKO_POSTGRES_DSN` | 該 instance（或 `controller`）自己的角色，見[Postgres 的角色與連線](#postgres-的角色與連線) |
| md-agent、td-agent | `MFTIKO_INSTANCE`、`MFTIKO_REGISTRY`、`MFTIKO_PLAIN_HTTP` | 單一 registry 位址。`MFTIKO_PLAIN_HTTP` 是 `true` 或 `false` |
| sts-agent | `MFTIKO_INSTANCE`、`MFTIKO_PLAIN_HTTP_HOSTS`（可省略） | 逗號分隔的 plain-HTTP host。空的表示沒有。策略與資料的 host 來自路徑 |
| 三種 agent | `MFTIKO_REGISTRY_CREDS`（可省略） | 空的就是匿名；有帳密時是一份 Docker `config.json`，多個 host 各一筆 `auths`，0600，屬該使用者 |
| md-agent | `NATS_URL`、`MFTIKO_NATS_CREDS` | creds 檔 `/etc/mftiko/md-agent/nats.creds` |
| md-agent | `MFTIKO_MD_ENDPOINTS`、`MFTIKO_MD_REST_ENDPOINTS`（可省略） | 空的就是交易所預設 URL；有覆寫時是 JSON 檔的路徑 |
| md-agent | `MFTIKO_PLAIN_HTTP_HOSTS`（可省略） | 自訂 MD 的 registry 裡走 plain HTTP 的 host，逗號分隔。`sources` 的 `repository` 自帶 host，不看 `MFTIKO_REGISTRY` |
| md-agent | `MFTIKO_NATS_ACCOUNT`、`MFTIKO_MD_SOURCE_KEY`（可省略） | 開啟自訂 MD（session spec 的 `sources`）才要。account 的公鑰，與種子檔 `/etc/mftiko/md-agent/source-signing.nk`（`mftiko-nats-dev` 的 `keys/md-source-{inst}.nk`）的路徑。這把金鑰只簽得出這個 instance 的自訂 worker（E24-D005）；省略就只跑內建，宣告的 feed 回 `sources_not_enabled` |
| td-agent、sts-agent | `NATS_URL`、`MFTIKO_NATS_ACCOUNT` | account 的公鑰。簽章種子是固定路徑 `/etc/mftiko/<服務>/nats-signing.nk` |
| td-agent | `MFTIKO_TD_ENDPOINTS`、`MFTIKO_TD_REST_ENDPOINTS`（可省略） | 同 MD，空的就是預設 |
| td-agent | `MFTIKO_TD_DECLARED_WORKERS`（可省略） | `true` 才跑帳號上宣告的 TD 實作，見[開啟自訂 TD](#開啟自訂-td)。省略或 `false` 是只跑內建；寫成別的值 agent 不啟動。unit 不展開它，由行程自己讀 |
| td-agent | `MFTIKO_PLAIN_HTTP_HOSTS`（可省略） | 自訂 TD 的 registry 裡走 plain HTTP 的 host，逗號分隔 |
| sts-agent | `MFTIKO_STS_DATA_REPOSITORY`（可省略） | 資料 artifact 的完整路徑 `host/path`，`state_out` 推到這裡。空的表示 session 結束後非空的 volume 留在主機上、不推；設好之後重啟 sts-agent 才會推（E09-D100）。推送要有這個 repository 的寫入權限 |
| sts-agent | `MFTIKO_MAX_UNPACKED_BYTES`、`MFTIKO_MAX_UNPACKED_FILES`（可省略） | 一個 rootfs 或一個 input 解開後的大小與 entry 數。省略或 0 是 4 GiB、100,000。負值讓 agent 不啟動。unit 不展開這兩個變數，行程把它們當 `-max-unpacked-bytes`、`-max-unpacked-files` 的預設。要與 `mftiko-pack data` 的同名旗標一起調。rootfs 與每個 input 各自比 |
| sts-agent | `MFTIKO_LOG_TOKEN_SHA256`；`MFTIKO_LOG_LISTEN`、`MFTIKO_LOG_ADVERTISE`、`MFTIKO_LOG_MAX_STREAMS`、`MFTIKO_LOG_MAX_RATE`、`MFTIKO_LOG_MAX_BYTES`、`MFTIKO_LOG_KEEP`（可省略，unit 有預設） | log token 的 SHA-256，64 個小寫 hex。其餘見 [session log 端點](#session-log-端點) |
| mftiko-latency-exporter | `MFTIKO_LATENCY_ADDR` | 私有的 `host:port`。見[延遲 exporter](#延遲-exporter) |
| API | `MFTIKO_ACCOUNT_KEYS`、`MFTIKO_POSTGRES_DSN` | 帳號憑證的 AEAD 金鑰（E21-D020）、資料庫擁有者的 DSN。log token 不在 env，是檔案 `/etc/mftiko/api/log-token` |
| API | `MFTIKO_GOOGLE_CLIENT_SECRET`、`MFTIKO_DISCORD_CLIENT_SECRET`（可省略） | 有設定該 provider 才要，見[登入與使用者](#登入與使用者) |
| SYM | `DATABASE_URL`、`NATS_URL` | `-nats-creds` 固定 `/etc/mftiko/sym/nats.creds`，即 `mftiko-nats-dev` 的 `creds/sym-{inst}.creds`（E12-D079）。`MFTIKO_SYM_FEEDS` 可省略，省略就是全部 feed |
| SYM | `MFTIKO_SYM_GRPC_ADDR`、`MFTIKO_SYM_GRPC_TOKEN_FILE`（可省略） | 對外的 gRPC（契約 S）。兩個都省略就不開，SYM 只走 NATS。開的時候是私有的 `host:7450` 與 `/etc/mftiko/sym/grpc-tokens`；只給位址不給 token 檔，SYM 起不來（E22-D007）。見 [SYM 的 gRPC](#sym-的-grpc) |

MD、TD 的 `MFTIKO_PLAIN_HTTP` 一定要是 `true` 或 `false`。unit 把它展開成 `-plain-http=${MFTIKO_PLAIN_HTTP}`，空字串這個旗標不收。STS 的 `MFTIKO_PLAIN_HTTP_HOSTS` 可以是空的（E10-D124）。

`MFTIKO_ACCOUNT_KEYS` 是所有 API replica 共用的一把（E21-D020），不進 Postgres。格式是 `v<版本>:<32 bytes 的 standard base64>`，逗號分隔，第一把用來加密，其餘只解密，版本號不可重複。少了或格式不對，API 起不來，錯誤不會印出金鑰。產生一把：

```sh
printf 'v1:%s\n' "$(openssl rand -base64 32 | tr -d '\n')"
```

換鑰時把新版本放在最前面，舊版本留在同一串，等每個 replica 的 `mftiko_account_key_old` 回到 0 再拿掉舊版本。步驟與拿太早的後果見 [runbook](runbook.md#261-輪換-api-的帳號金鑰)。金鑰遺失，帳號要重新輸入（E21-D003）。

API 的 JSON 沒有 TD 公鑰。`/td/{inst}/pubkey` 由該 TD agent 在當選後寫，API 只讀（E21-D004、E21-D064）。設定檔裡還有 `td_keys` 時 API 拒絕啟動。agent 還沒寫上公鑰時，要封給該 instance 的 session 回 409 `td_pubkey_unavailable`。

## 登入與使用者

依 [DECISIONS.md](DECISIONS.md) E26-D001–E26-D005、E26-D008、E26-D009。人以帳號密碼登入 console 與 CLI，使用者存在 Postgres 的 `users`；程式用[在 console 發的 token](#給程式用的-token)，或 API JSON 的靜態 token（`users[]`，README「API authentication」）。

**第一個使用者。** 還沒有任何使用者時，console 的登入頁直接讓人建立，先到先得。所以新部署、或從 E26 之前的版本升級，**在 API 對外之前先在主機上建好**，就沒有這段空窗：

```sh
B=/opt/mftiko/releases/<tag>/bin                    # 還沒 switch 也能跑
"$B/mftiko-migrate" -database "$DATABASE_URL" up    # 升級時：先套 0016，只新增表，舊版照跑
"$B/mftiko-user" -database "$DATABASE_URL" set <名字>
```

只有自己連得到的環境，直接打開 console 建立即可。API 的 log 有一行 `first user created`，帶名字與來源位址。

**忘記密碼、多一個人、刪掉一個人**都用 `mftiko-user`（`set`、`list`、`delete`），不必重啟 API。`set` 會讓那個人在所有地方登出，跑著的 API 最多 30 秒後生效。密碼 8 個字元以上、72 bytes 以下。知道舊密碼時，在 console 的 Settings（點自己的名字）改。

**session** 是 `user_sessions` 的一列，30 天到期，只存 token 的 SHA-256。懷疑外洩就 `mftiko-user set` 換密碼，或 `DELETE FROM user_sessions` 讓全部人重新登入。**兩者都不影響 token**：拿到密碼的人可能發過一把，要到 Settings 的清單再看一遍，或 `DELETE FROM user_tokens` 全部撤銷。Postgres 停機時，已經登入的人照樣看得到 console（該 replica 查過的 session），不能新登入。

**HTTPS。** cookie 一律 `Secure`（E10-D050）。不在 localhost 又走明文 HTTP 時，瀏覽器不會留下 cookie，登入頁會說明原因。

### 給程式用的 token

console 的 Settings（點自己的名字）→「Access tokens」：取名字、建立，**值只顯示這一次**，複製到程式的設定。程式以 `Authorization: Bearer <token>` 送；CLI 與腳本放在 `MFTIKO_TOKEN`。

- 建立後立刻能用，不必重啟 API。沒有到期時間，改密碼不影響它。權限和發的人相同，只差不能改密碼、連結帳號，也不能發或撤銷 token。
- 名稱取程式的名字，一個程式一把：Audit 頁以它分辨，撤銷時也只影響那一個。
- 清單有「Last used」（精度 30 秒）。撤銷立刻生效，其他 replica 最慢 30 秒。
- 換一把：發新的（名稱不能和還在的重複），換掉程式的設定，等舊的「Last used」不再動，再撤銷舊的。
- Postgres 停機時，該 replica 30 秒內查過的 token 照樣有效，沒查過的回 503。設定檔裡的靜態 token 不受影響；不能跟著 Postgres 一起停的程式用那一種。

### 誰做了什麼（Audit）

console 的 Audit 頁由新到舊列出操作：時間、誰、用什麼（Console、CLI、哪一把 token、設定檔的 token、密碼、Google 或 Discord）、做了什麼、結果。被拒絕的也在裡面，例如密碼錯誤的登入。可以只看其中一種或一把 token；「Details」是原始請求，密碼與憑證已遮蔽。

讀取不列，但一樣記在 Postgres 的 `audit`。要查就下 SQL，例如某一把 token 最近讀了什麼：

```sql
SELECT to_timestamp(at_ns / 1e9) AS at, method, path, status, remote_addr
FROM audit WHERE auth = 'token' AND token_name = 'pms' ORDER BY id DESC LIMIT 50;
```

`0017` 以前的列沒有 `auth`，頁面顯示「Not recorded」。

建立帳號與更換憑證的那一列有新的 API key 的頭尾；更新帳號而沒有這一段，就是沒換憑證（E21-D088）。`0018` 以前的列一律沒有，分不出來。

### Google 與 Discord 登入（可省略）

1. 在 provider 註冊一個 OAuth client（Google 是「Web application」），redirect URI 填 `<public_url>/api/v1/auth/oauth/google/callback`，Discord 是 `…/discord/callback`。
2. API JSON 加上 `public_url` 與要用的 provider，client secret 放 `/etc/mftiko/api/env`，重啟 `mftiko-api`：

   ```json
   "public_url": "https://mftiko.example.com",
   "oauth": {"google": {"client_id": "…"}, "discord": {"client_id": "…"}}
   ```

3. 先以密碼登入，在 Settings 按 Link。之後登入頁的按鈕就能用。

- **只有連結過的帳號能登入**，看的是 provider 的永久 id，不是 email。沒連結的帳號，登入頁會說明。
- `public_url` 是瀏覽器看到的位址，`https://`，或 localhost 的 `http://`；沒有路徑。provider 不必連得到它，但 API 主機要連得出去：Google 是 `oauth2.googleapis.com` 與 `openidconnect.googleapis.com`，Discord 是 `discord.com`，都是 443。
- 設了 `oauth` 卻少 secret 或 `public_url`，API 起不來，錯誤會寫少了哪一個。拿掉 provider 就停用，已有的連結留在資料庫。
- 失敗的原因在 API 的 log（`"message":"oauth"`）。

## controller

依 [DECISIONS.md](DECISIONS.md) E12-D044–E12-D048（E12-08，#381）。

一期在主機 A 跑一個 `mftiko-controller`。Unix 使用者是 `mftiko-controller`，unit 是 `mftiko-controller.service`（`Restart=always`，E12-D019、E12-D044）。設定是 `/etc/mftiko/controller/deployment.json`，祕密在 `/etc/mftiko/controller/env`。沒有熱備援。行程退出後由 systemd 拉回。

它讀 `/etc/mftiko/controller/deployment.json`，以角色 `controller` 連 Postgres。部署 JSON 只有兩個欄位：`instances`（instance 到 region）與 `planes`（instance 到平面）。不認得的欄位會被拒絕，留著 `regions` 或 `endpoints` 的舊檔起不來。

副本超過 15 秒沒有更新就算過舊（W9），controller 不再做刪除類的決定。API 的 `unavailable_after`（`mftiko_region_available`、`/readyz`）是另一個設定，預設也是 15 秒。

換版：`mftiko-release switch` 會重啟本機已啟用的 controller（順序見 [release.md](release.md)）。需求留在 store，session worker 在 agent 的 cgroup。controller 重啟不停止它們。testnet 上的重啟、換版與斷線恢復留給 #385。

換主機：先在舊主機 `systemctl disable --now mftiko-controller`（否則 `Restart=always` 會再拉起來），再在新主機啟動。兩個同時跑時只有一個拿得到租約，另一個一直重試，不會寫壞東西，但那是設定錯誤。

連不上 Postgres 時維持現狀：不刪需求，也不另外寫斷線邏輯。告警用既有的 `mftiko_region_available`，見下方監控。

## Postgres 的角色與連線

依 [DECISIONS.md](DECISIONS.md) E25-D002、E25-D003、E25-D009、E25-D014（#608）。整個部署只有一個 Postgres。API 自己的表、SYM 的表，以及控制面的 store（schema `cp`）都在裡面。

| 角色 | 誰用 | 能做什麼 |
|---|---|---|
| 資料庫的擁有者（例如 `mftiko`） | API、`mftiko-migrate`、`mftiko-store` | 全部。要有 `CREATEROLE`，不必是 superuser |
| `controller`，以及每個 instance 一個同名角色 | controller 與該 agent | 只有 `cp` 的五個函數；讀寫哪些 key 由函數依角色檢查（PROTOCOL §3.2 W1） |

SYM 照舊用自己的 `DATABASE_URL`。

**主本。** 角色的密碼在主機 A 的 `/etc/mftiko/pg/`（`root:root` 0700），每個角色一個同名檔案（0600）。服務讀的是 `/etc/mftiko/<服務>/env` 裡的 `MFTIKO_POSTGRES_DSN`。以下命令都在主機 A 以 root 執行，`DATABASE_URL` 是擁有者的 URL，不要印出來。

### 建立角色

新部署、部署 JSON 增減 instance、還原到新的 cluster 之後都做同一件事：

```sh
mftiko-migrate up                               # 第一次；mftiko-release switch 會做
install -d -o root -g root -m 0700 /etc/mftiko/pg
mftiko-store roles -in /etc/mftiko/controller/deployment.json -apply -secrets /etc/mftiko/pg
```

- 缺的角色會建立，每個印一行 `created <角色>, password generated into …`；檔案已經在就用它，不另外產生。已有的角色不改密碼。
- 權限整份換成部署 JSON 推導出來的。離開部署的 instance 立刻什麼都不能做，會印出來，角色本身留著。
- 不加 `-apply` 只印出角色與權限，不連資料庫。

再把 DSN 寫進該服務的 env（密碼只有英數、`-` 與 `_`，不用跳脫），啟動 unit：

```sh
MFTIKO_POSTGRES_DSN=postgres://<角色>:<密碼>@<主機 A 的私有位址>:5432/mftiko
```

### 連線

- **直接連 Postgres，不要經過 PgBouncer 之類的連線池。** store 靠 `LISTEN` 收通知，也靠連線參數設定逾時。
- `pg_hba.conf` 只對部署的主機開放，用 `scram-sha-256`。跨主機只走私有網路或 VPN。要 TLS 就用 `hostssl`，並在 DSN 加上 `?sslmode=verify-full&sslrootcert=<CA>`。
- **連線數：** 每個 agent 與 controller 平常約 3 到 6 條，換版時新舊會重疊，每個角色最多 12 條。API 每個副本約 8 條。`max_connections` 要放得下全部，再留給 SYM 與維運。
- agent 的角色有 5 秒的 `statement_timeout` 與 `idle_in_transaction_session_timeout`，由 `roles -apply` 設定。
- **Postgres 的位置決定控制面的延遲，也決定它在不在。** 遠端 region 的 agent 每一次寫入都要跨 region 來回；斷線超過租約的時間（15 秒），那個 agent 就沒有 term，等連回來再參選。worker 與行情、下單都不經過它，照跑。

### 看 store

```sh
mftiko-store status                             # revision、每個 instance 的 epoch 與誰持有
mftiko-store get /mftiko/v1/sts/<inst>/         # 一個前綴底下的 key，一行一個 JSON；封起來的憑證不印
```

不要用 SQL 改 `cp` 底下的表。

### 輪換密碼

```sh
mftiko-store passwd -secrets /etc/mftiko/pg <角色>
```

它產生新密碼、改 Postgres，再換掉 `/etc/mftiko/pg/<角色>`。已經開著的連線不受影響，**新的連線馬上要用新密碼**，所以接著就改該服務的 env 並 `systemctl restart`。agent 停著的時候 worker 照跑。

改到一半失敗時，新密碼留在 `/etc/mftiko/pg/<角色>.new`。先看哪一個連得上，再決定留哪一個。擁有者的密碼用 `psql` 的 `\password` 改，然後更新 API、SYM 與 `mftiko-release` 的 env。

## Postgres 備份與還原

依 [DECISIONS.md](DECISIONS.md) E25-D011（#608）。控制面的狀態在 Postgres，**備份是必要的**。沒有備份就只能重新建立每一個 session。

### 備份

備份的排程由部署端安排，至少每小時一份，並複製到另一台主機。整個資料庫一起備份，不要只備份幾張表：

```sh
pg_dump -Fc -f /var/backups/mftiko/pg/$(date -u +%Y%m%dT%H%M%SZ).dump "$DATABASE_URL"
```

- `pg_dump` 不含角色。角色的密碼在 `/etc/mftiko/pg/`，另外備份。
- 帳號金鑰與 TD 私鑰**不能**跟它放在一起，見[祕密的備份與還原](#祕密的備份與還原)。
- 要更小的損失，就用 Postgres 的 WAL 歸檔（PITR）或串流複製。還原或切換到非同步的 standby 之後，一樣要做下面第 3 步起的每一步：少掉幾秒的寫入，也是倒退。

### 還原

還原之後，資料庫回到備份那一刻，主機上的 worker 沒有。下面的順序在 `deploy/open` 的 `TestRestore` 裡每次 CI 都跑。

1. **停掉所有寫入的服務**，每台主機：`systemctl stop mftiko-sts-agent mftiko-md-agent mftiko-td-agent mftiko-controller mftiko-api mftiko-sym mftiko-mdfetch`，以及其他連這個資料庫的服務。worker 照跑。
2. **還原資料庫**，在主機 A：

   ```sh
   sudo -u postgres psql -c 'ALTER DATABASE mftiko RENAME TO mftiko_before_restore' -c 'CREATE DATABASE mftiko OWNER mftiko'
   pg_restore --exit-on-error -d "$DATABASE_URL" <備份檔>
   ```

   改名時說有人連著，就是還有服務沒停。

3. **往前跳：** `mftiko-store restored`。它把 revision 與每個 epoch 加上 10 億，並換掉 store 的 id。**沒做這一步，agent 會被 shim 以 `stale_epoch` 拒絕。** 只做一次，在任何服務啟動之前。
4. **角色：** `mftiko-store roles -in /etc/mftiko/controller/deployment.json -apply -secrets /etc/mftiko/pg`。新的 cluster 上沒有角色，這裡會用原本的密碼建回來；備份之後才加的 instance 也在這裡補上。
5. **先結束備份之後已經結束的 session。** 備份說它們還在跑，agent 看到主機上沒有 worker，會**重新啟動它們並繼續交易**，跟主機重開之後一樣。只啟動 API，找出沒有 worker 的 session：

   ```sh
   systemctl start mftiko-api
   mftiko session list -active true          # 記下每個 id 與它的 STS instance
   # 在該 STS 主機上，對每個 id：印出來的就是沒有 worker 的
   for id in <id> …; do
     h=$(printf 'sts/%s' "$id" | sha256sum | cut -c1-16)
     test -S /var/lib/mftiko/sts-agent/run/sts/$h.sock || echo "$id"
   done
   mftiko session end <id>                   # 對每個印出來的
   ```

   確定要讓它重新啟動的才留著。
6. **啟動其餘的服務**：主機 A 先 controller 與 SYM，再每台主機的 agent。
7. **驗證：**
   - agent 的 log 有 `shims adopted`，沒有 `stale_epoch`；`systemctl show -p NRestarts <unit>` 不再增加；`mftiko-store status` 的每個 instance 都有人持有。
   - `mftiko_agent_up`、`mftiko_controller_leader`、`mftiko_region_available` 都是 1；API `/readyz` 是 200。
   - 備份之後才建立的 session 沒有了，對應的 worker 由 agent 停掉。要的話重新建立。
   - 備份之後改過憑證的帳號，要重新輸入。
   - 確認之後刪掉 `mftiko_before_restore`。

## 從 etcd 換到 Postgres

依 [DECISIONS.md](DECISIONS.md) E25-D012（#608）。從最後一個有 etcd 的版本升到這一版，只做一次。更早的版本先升到那一版（它的文件在那個 tag 裡），再照這裡做。

控制面會停幾分鐘：這段時間不能建立或結束 session，worker 與交易照跑。`<tag>` 是新版，`$NEW` 是 `/opt/mftiko/releases/<tag>/bin`。命令以 root 執行。

**0. 事前準備。** 這一步不動任何行程，舊版照跑。

1. 每台主機 `mftiko-release fetch <tag> && mftiko-release install`。不要 `switch`。
2. 主機 A：`$NEW/mftiko-migrate up`。它只多一個 schema `cp`，舊版不受影響。
3. **新的部署 JSON**，拿掉 `regions`，只留 `instances` 與 `planes`。放在每台主機每一份舊檔旁邊，檔名加 `.pg`：`/etc/mftiko/{md,td,sts}-agent/topology.json`、`/etc/mftiko/{controller,api}/deployment.json`。
4. **角色與 env**：照[建立角色](#建立角色)，`-in` 用新的 JSON。每個 agent 與 controller 的 env 複製成 `env.pg`，拿掉 `MFTIKO_ETCD_PASSWORD`（與 `MFTIKO_ETCD_PASSWORD_<region>`），加上 `MFTIKO_POSTGRES_DSN`。API 的 env 只要拿掉 etcd 的密碼。
5. 從每台主機以每個角色試連一次：`psql "<該服務的 DSN>" -c 'SELECT 1'`。連不上就先修 `pg_hba.conf`、`listen_addresses` 與防火牆。
6. 照舊版的程序存一份 etcd 快照，再 `pg_dump` 一份。

**1. 停控制面。** 每台主機 `systemctl stop mftiko-sts-agent mftiko-md-agent mftiko-td-agent`，主機 A 再 `systemctl stop mftiko-controller`。要用 `stop`，不要 `kill`。

**2. 等 API 對完帳，再停它。** 這個數字要是 0，最多等兩分鐘：

```sh
psql "$DATABASE_URL" -Atc "SELECT count(*) FROM session_records WHERE state = 'pending'"
systemctl stop mftiko-api
```

**3. 匯出，每個 region 的 etcd 各一份**（`etcdctl` 的設定照舊版的文件，用 root）：

```sh
etcdctl get --prefix /mftiko/v1/ -w json > /root/etcd-<region>.json
```

**4. 匯入**，在主機 A。第一個命令只檢查，看它列出的數量合不合理：

```sh
$NEW/mftiko-store import /root/etcd-*.json
$NEW/mftiko-store import -apply /root/etcd-*.json
$NEW/mftiko-store roles -in /etc/mftiko/controller/deployment.json.pg -apply -secrets /etc/mftiko/pg   # 再一次：退役的 instance 現在才看得出來
```

- `is running: stop every agent`：還有 agent 沒停，或剛停、租約還沒過期。確認之後從第 3 步再來。
- `rows of session_records are pending`：API 停得太早。啟動舊的 API，從第 2 步再來。
- `the store is not empty`：已經匯入過，或有新版的服務啟動過。

**5. 換檔並換版。** 每台主機把 `.pg` 的檔案換上（舊的留成 `.etcd`），先主機 A 再主機 B `mftiko-release switch <tag>`。

**6. 確認**，照 [runbook §2.1](runbook.md#21-換版) 第 3 步。另外：`mftiko-store status` 的每個 epoch 都比匯入時大；session 的 incarnation 沒有增加；結束一個不重要的 session，確認它真的停。

**7. 收掉 etcd。** 確定不回退之後（例如跑滿一週）：每台主機 `systemctl disable --now etcd mftiko-etcd-backup.timer`，刪掉 `/etc/systemd/system/` 裡的 `etcd.service` 與 `mftiko-etcd-backup.*`、`/etc/mftiko/etcd/`、`/var/backups/mftiko/etcd/`、`/var/lib/etcd` 與那些 `.etcd` 檔。快照裡有封起來的帳號憑證，要一起刪。備份改照[上一節](#備份)。

### 回退

**第 4 步之前**：啟動舊版的服務就好，什麼都沒變。

**之後**：etcd 停在匯出的那一刻，所以回退等於還原到那一刻。

1. 每台主機停掉新版的服務（同還原的第 1 步）。
2. etcd 的 epoch 比 shim 記得的小，要先加大。以**舊版**的 binary，每個 region 一次：`mftiko-etcd-backup -in <舊的部署 JSON> -secrets /etc/mftiko/etcd -raise-epochs -region <region> -by 1000000`。
3. 把 `.etcd` 的檔案換回來。
4. 換版之後結束過的 session，etcd 說它還在跑，舊版的 agent 會重新啟動它。所以先只換回並啟動 API（`mftiko-release rollback` 會重啟全部，先 `systemctl disable` 其他 unit），`mftiko session end` 那些 session，再啟用並啟動其他的。沒有結束過任何 session，就直接 `mftiko-release rollback`。
5. 換版之後建立的 session 沒有了，worker 由 agent 停掉。

**演練。** 2026-12-28 在一台開發機上以真的行程跑過：舊版跑著兩個 session（一個用內建行情，一個用宣告的來源），照上面的順序匯出、匯入、換版，再回退。每個 shim 與 worker 的 PID 都沒變，incarnation 沒增加。沒有在兩台主機或 testnet 上跑過。

## 祕密的備份與還原

依 [DECISIONS.md](DECISIONS.md) E21-D003、E21-D004、E21-D038、E21-D079–E21-D081（E21-10，#522）。這一節講的兩把金鑰不在 Postgres 的備份裡，也**不能跟它放在一起**：

| 祕密 | 在哪裡 | 跟哪一份備份放在一起，就解得開帳號 | 遺失的後果 |
|---|---|---|---|
| API 的帳號金鑰 `MFTIKO_ACCOUNT_KEYS` | 每個 API replica 的 `/etc/mftiko/api/env` | Postgres（`accounts.credentials`）：**所有**帳號 | 每個帳號要重新輸入憑證（E21-D003） |
| TD 私鑰（seal key） | 每台 TD 主機的 `/etc/mftiko/td-agent/seal.key`（0600，`mftiko-td`） | Postgres（`account_replicas` 與 store 的 `/td/{inst}/account/`）：該 instance 的帳號 | 換一把新的，API 從 Postgres 重封，不用重新輸入（E21-D038） |

### API 的帳號金鑰

- **產生：** 見 [systemd](#systemd) 最後的 `openssl rand`。新部署從 `v1` 起，版本號不重複。
- **交付：** 整串寫進每個 API replica 的 `/etc/mftiko/api/env`（0600，root），所有 replica 同一份（E21-D020）。用 ssh 直接寫到目標主機。不要經過票、聊天、git 或 CI 變數，也不要當命令列參數（會留在 process list 與 shell history）。
- **換鑰：** [runbook §2.6.1](runbook.md#261-輪換-api-的帳號金鑰)。
- **備份：**
  - 每次產生或換鑰之後，把整串（含仍在盒子裡的舊版本）存一份到**不放 Postgres 備份的地方**，例如密碼管理器或離線媒體。不要放進 `pg_dump` 的目錄、同一台備份主機或同一個 bucket。兩者都拿到就能解開每個帳號，只拿到一個解不開（E21-D003）。
  - **舊版本要留到用它加密的 Postgres 備份全部過期。** 版本從盒子拿掉、`mftiko_account_key_old` 回到 0 之後，線上已經用不到它。但更早的 `pg_dump` 裡，那些列還是那個版本；舊版本一丟，就不能從那些備份還原帳號。備份裡記下每個版本的產生日與拿掉日。
- **還原：**
  1. 把備份的整串原樣寫回每個 replica 的 env，重啟 `mftiko-api`。
  2. 資料庫也是從備份還原的話，列上的 `key_version` 都要在盒子裡：`SELECT key_version, count(*) FROM accounts GROUP BY 1`。缺的版本從金鑰備份補回去，放在第一把之後，再重啟。
  3. 確認：`mftiko_account_key_old` 有樣本，而且最後回到 0。log 沒有 `account credentials were not re-encrypted`（[runbook §2.6.1](runbook.md#261-輪換-api-的帳號金鑰)）。要真的解開一次，就建立一個帶帳號的 session：API 從 AEAD 重封給 TD instance，建立成功就表示解得開。
- **整串遺失：** 產生一把新的（版本號不要沿用），重啟 API，再對每個帳號 `mftiko account update <api_id> -key-file … -secret-file …` 重新輸入憑證。`api_id` 不變，所以 session 紀錄與 PMS 的歷史仍對得上。輸入之前，那個帳號不能建立新 session。已經封給 TD instance 的副本不受影響，正在跑的 session 照跑（E21-D034）。

### TD 私鑰

- **產生與交付：** 在該 TD 主機上 `mftiko-seal keygen -key /etc/mftiko/td-agent/seal.key`，再 `chown mftiko-td`。私鑰不離開這台主機。公鑰由 TD agent 當選後寫進 store 的 `/td/{inst}/pubkey`（E21-D004），不用交給 API。
- **備份：** 每個 instance 各存一份，同樣不放在 Postgres 備份旁邊。TD 私鑰加上 Postgres 的備份，就解得開那個 instance 上所有帳號的副本。
- **還原：** 放回同一個檔案（0600，`mftiko-td`），`systemctl restart mftiko-td-agent`。公鑰不變，API 什麼都不做。確認：`mftiko-seal pubkey -key /etc/mftiko/td-agent/seal.key` 與 `mftiko-store get /mftiko/v1/td/<inst>/pubkey` 相同。
- **遺失或外洩：** 產生一把新的、重啟 td-agent。agent 當選後發布新公鑰。API 記 error log `td pubkey changed`、`mftiko_td_pubkey_changed_total{td_instance}` 加一，並從 Postgres 重封該 instance 的每個副本（E21-D038）。worker 在 spawn 時才解開憑證，所以正在跑的 worker 不受影響。重封寫完之前重新 spawn 的 worker 會 `REJECTED`（`credentials_other_key`），重封之後下一次就成功。外洩的話，舊的 Postgres 備份仍解得開，該 instance 上的帳號也要到交易所換 key。

### 公鑰第一次被採信（TOFU）

API 第一次看到某個 instance 的 `/td/{inst}/pubkey` 就採信，把 SHA-256 指紋記進 `td_pubkeys`，不告警（E21-D004、E21-D041）。第一次採信可不可靠，靠的是 store 的權限：除了資料庫的擁有者，只有該 instance 的角色能寫這把 key。新增 TD instance，或第一次換到 E21 的版本時，在**建立第一個用它的 session 之前**，於主機 A 檢查：

1. **只有該 instance 的角色能寫。** 在主機 A 列出寫得到這把 key 的角色，只能印出 `<inst>`：

   ```sh
   psql "$DATABASE_URL" -Atc "SELECT role FROM cp.perm WHERE write AND '/mftiko/v1/td/<inst>/pubkey' = key
     OR write AND range_end <> '' AND '/mftiko/v1/td/<inst>/pubkey' >= key AND '/mftiko/v1/td/<inst>/pubkey' < range_end"
   ```

   印出別的，就是有人改過 `cp.perm`。重跑 `mftiko-store roles -apply` 會整份換回來；先查清楚是誰改的。這個角色的密碼只在該 TD 主機的 `/etc/mftiko/td-agent/env` 與主機 A 的 `/etc/mftiko/pg/<inst>`。
2. **store 上的值就是那台主機的私鑰推出來的。** 在 TD 主機上算，與主機 A 讀到的比對：

   ```sh
   # TD 主機
   /opt/mftiko/current/bin/mftiko-seal pubkey -key /etc/mftiko/td-agent/seal.key
   # 主機 A
   mftiko-store get /mftiko/v1/td/<inst>/pubkey
   ```

3. **API 記下的指紋就是這把。** 指紋是公鑰 32 bytes 的 SHA-256：

   ```sh
   # 主機 A；兩行要相同
   psql "$DATABASE_URL" -Atc "SELECT encode(fingerprint, 'hex') FROM td_pubkeys WHERE td_instance = '<inst>'"
   echo '<上一步的公鑰>' | base64 -d | sha256sum
   ```

三項都對才建立 session。任一項不對，就是有別人寫了這把 key：查清楚是誰、收回多出來的寫入權，再 `systemctl restart mftiko-td-agent`。agent 當選時發現值不同，會寫回自己的公鑰（E21-D004）；API 視為指紋改變，重封該 instance 的副本（E21-D038）。在這之前 API 已經封給錯的公鑰的帳號（`account_replicas` 有那個 instance 的列），都當成外洩，到交易所換 key。之後每次指紋改變都有 error log `td pubkey changed` 與 `mftiko_td_pubkey_changed_total`。沒有換 TD 私鑰時它增加了，照第 1 步查。

## 輪替

- 每個 stream（stdout、stderr 各自）寫到 64 MiB，寫完那一行就輪替：`{h}.stdout` 改名成 `{h}.stdout.1`，原來的 `.1` 改成 `.2`，依此類推。一行不會被切到兩個檔，所以 Loki 收到的也是整行（E16-D037）。一個檔最多是上限加 64 KiB；比這還長的行在那裡切開。
- 每個 stream 保留 5 個檔案，包含正在寫的那個；最舊的刪掉。所以一個 worker 的 stdout 最多約 320 MiB，stderr 也一樣。
- 這是預設值（`Launch.output.max_bytes`、`keep`）。下限 64 KiB，`keep` 上限 100。
- `{h}.shim.log` 寫到 10 MiB、寫完那一行就輪替，保留 3 個檔案，含正在寫的（E12-D042）。agent 仍把這個檔接到 shim 的 stdout、stderr，不接 pipe；shim 自己重新開啟並輪替，所以 agent 不在之後還寫得進去。三個平面的 shim 都一樣。
- MD、TD 在啟動時，以及之後每小時，刪掉不再出現的 worker key 的 stdout、stderr、`.shim.log` 與輪替檔。最後修改時間要嚴格早於 `-log-retain-days`（預設 7，小於 1 不接受）。mtime 剛好在界線上的留下。這個旗標不寫進 systemd unit。
- 還算「出現」的不刪：agent 看得到的 worker、這一輪計畫裡的、仍留著 `WorkerStatus` 的、接不上的 shim、以及 `{h}.sock` 還在的。正在跑的 worker 的舊輪替檔因此留下，份數由上面的保留數管，不由 7 天管。
- 只刪一般檔。名稱是 16 個十六進位字的 `.stdout`、`.stderr`、`.shim.log`，輪替的數字沒有前導零。其他檔（例如 `notes.txt`）、目錄、symlink 留下。log 目錄不在不是錯誤。socket 目錄讀不了就這一輪完全不刪。
- 清理失敗只寫 warn，agent 不因此退出。STS 不走這條：仍是 spec 被刪之後才清，輪替出來的 `.shim.log.N` 也在那一次刪掉。

## session log 端點

依 [DECISIONS.md](DECISIONS.md) E14-D001、E14-D002、E14-D019–E14-D030（E14-08，#443）與 [PROTOCOL.md](PROTOCOL.md) §11。`mftiko session logs`、`export-logs` 與 console 的 Logs 區塊經 API 讀 STS worker 的 stdout、stderr：API 依 spec 的 `sts_instance`，連到該 instance 當選 leader 的 `AgentRecord.log_addr`。檔案仍是 shim 寫的那一份，SSH 讀檔照舊可用。

### port 與防火牆

- STS agent 聽 `MFTIKO_LOG_LISTEN`（unit 預設 `:7442`）。`log_addr` 是 `MFTIKO_LOG_ADVERTISE`；空的就是主機名加實際的 port（E14-D019）。API 主機要解析得到這個名字，名字不對就給 `MFTIKO_LOG_ADVERTISE=<私有 IP>:7442`。
- **只開給 API 主機。** 這條是明文 HTTP，一期不開 TLS（E14-D001），與 NATS 一樣只走私有網路或 VPN（E12-D052）。主機 B 的 7442 只允許主機 A（API 所在）連入。
- 聽不起來（port 被占用）時，agent 照常選主、跑 session，每 5 秒重試，log 有 `log listen`。聽上之後才寫 `log_addr`（E14-D021）。
- MD、TD、controller 沒有這個端點。

### token

- 一份共用的 bearer。API 存 token 本身：`/etc/mftiko/api/log-token`（0600，`mftiko-api`），unit 以 `-log-token` 傳入，啟動時讀一次（E14-D026）。STS 只存它的 SHA-256：`/etc/mftiko/sts-agent/env` 的 `MFTIKO_LOG_TOKEN_SHA256`（E14-D020）。
- 每個 API 副本是同一份 token，每台 STS 主機是同一個 SHA-256。
- 產生（在主機 A，以 root）：

  ```sh
  (umask 077 && openssl rand -base64 32 | tr -d '\n' >/etc/mftiko/api/log-token)
  chown mftiko-api /etc/mftiko/api/log-token
  tr -d '\n' </etc/mftiko/api/log-token | sha256sum | cut -d' ' -f1   # 這個值寫進每台 STS 的 MFTIKO_LOG_TOKEN_SHA256
  ```

  token 去掉前後空白之後至少 32 bytes，不得含空白、控制字元或非 ASCII。不合格時 API 起不來，錯誤不印 token。
- **檔案不在，API 起不來。** unit 一定帶 `-log-token`。只有不帶這個旗標的行程（不是 systemd 的部署）會照常起來，兩個 log 端點回 503 `logs_unavailable`。
- STS 的 `MFTIKO_LOG_TOKEN_SHA256` 是空的：端點不開，`log_addr` 留空，log 一行 `log endpoint disabled: -log-token-sha256 is empty`，agent 照常跑。不是 64 個小寫 hex：agent 在選主前以 exit 2 結束。

### 輪換 token

沒有新舊並存，換的時候讀 log 會短暫回 `logs_unavailable`。

1. 照上面產生新的 token 與 SHA-256。
2. 每台 STS 主機改 `MFTIKO_LOG_TOKEN_SHA256`，`systemctl restart mftiko-sts-agent`。只停 agent，shim 與 worker 繼續跑（[systemd](#systemd)）。
3. 每個 API 副本換 `/etc/mftiko/api/log-token`，`systemctl restart mftiko-api`。
4. 確認：`mftiko session logs <跑著的 session> --tail 1` exit 0。

第 2 步到第 3 步之間，API 帶舊 token，agent 回 401，API 轉成 `logs_unavailable`（E14-D013）。

### 上限

| env | unit 預設 | 意思 |
|---|---|---|
| `MFTIKO_LOG_MAX_STREAMS` | 16 | 同時進行的讀取與匯出。超過回 503 `Retry-After: 1`，API 重試後仍滿就是 `logs_unavailable`（E14-D022） |
| `MFTIKO_LOG_MAX_RATE` | 16777216 | 讀取速率，bytes/s。只放慢，不拒絕 |
| `MFTIKO_LOG_MAX_BYTES`、`MFTIKO_LOG_KEEP` | 0、0 | worker 輸出的輪替。0 是 shim 的預設 64 MiB、5 份（[輪替](#輪替)，E14-D023）。改了只影響之後啟動的 worker |

讀到已經被輪替掉的位置時，CLI 在 stderr 印 `mftiko: some output was rotated out`，console 顯示一行 `some output was rotated out`，然後從最舊還在的檔接著讀（E14-D017）。

## SYM 的 gRPC

依 [DECISIONS.md](DECISIONS.md) E22-D007、E22-D009、E22-D014、E22-D015（E22-08，#555）與 [PROTOCOL.md](PROTOCOL.md) §7.3 的契約 S。給 mftiko 以外的客戶端（例如 Python 的研究程式）讀商品資料：`mftiko.sym.v1.SymService` 的 `Get`、`GetByUid`、`List`、`Reverse`、`Revisions` 與串流 `WatchChanges`。沒有 Refresh（E22-D008）。內部平面仍走 NATS，開不開 gRPC 都不影響它（E22-D011）。

### 開啟

在 `/etc/mftiko/sym/env` 加兩行，`systemctl restart mftiko-sym`：

```sh
MFTIKO_SYM_GRPC_ADDR=<私有 IP>:7450
MFTIKO_SYM_GRPC_TOKEN_FILE=/etc/mftiko/sym/grpc-tokens
```

- 兩個都不設就不開：unit 把它們展開成空字串，`-grpc-addr` 空的就是關（E22-D007）。關的時候也不開下面的 LISTEN 連線（E22-D015）。
- 只設位址、沒設 token 檔，或 token 檔讀不了、格式不對、一個 token 都沒有，SYM 啟動就退出，`journalctl -u mftiko-sym` 有原因；錯誤不印 token。
- TLS 選配：`-grpc-tls-cert`、`-grpc-tls-key` 不在 unit 裡，要開就用 drop-in（`systemctl edit mftiko-sym`）覆寫 `ExecStart=`。預設是 h2c 明文。
- 起來之後 log 有 `serving grpc`（帶 `addr`、`tls`）與 `sym change listener up`。

### gRPC 的 port 與防火牆

- **7450/tcp，只開給要讀的客戶端主機**，走私有網路或 VPN，與 NATS、session log 一樣（E12-D052）。h2c 是明文，token 在線上看得到。
- `MFTIKO_SYM_GRPC_ADDR` 寫私有 IP，不寫 `:7450`：`:7450` 會聽到每張網卡，包括公網那張。
- 每個 RPC 一行 access log（`"message":"grpc"`，帶 `rpc`、`name`、`peer`、`code`、`took`），`name` 是 token 檔裡那一行的名字，查是誰在呼叫。health 不寫（E22-D014）。
- 多個 SYM replica 時，每個都可以開，客戶端連哪一個都一樣：任一 replica 的 `WatchChanges` 都收得到每張表的變更（E22-D009）。gRPC 的負載平衡不在一期（E22-D013）。

### gRPC 的 token

- `/etc/mftiko/sym/grpc-tokens`，0600，屬 `mftiko-sym`。一行一個 `name token`，空行與 `#` 開頭的行略過。名字或 token 重複都是錯。每個客戶端一個名字、一個 token，撤掉一個不必換其他人的。
- token 不分讀寫，一期也只有讀（E22-D008）。
- 產生一個（以 root）：

  ```sh
  token=$(openssl rand -hex 32)
  printf '%s %s\n' research "$token" >>/etc/mftiko/sym/grpc-tokens
  chown mftiko-sym /etc/mftiko/sym/grpc-tokens && chmod 0600 /etc/mftiko/sym/grpc-tokens
  systemctl restart mftiko-sym
  printf '%s\n' "$token"   # 交給客戶端，主機上不另外留
  ```

  token 不得含空白。客戶端每個呼叫帶 metadata `authorization: Bearer <token>`；沒帶或不符是 `Unauthenticated`。
- **SYM 只在啟動時讀這個檔。** 改了要 `systemctl restart mftiko-sym`。重啟會結束每條 `WatchChanges`（`Unavailable`），客戶端重連時拿一份新的 snapshot（E22-D015）。

### 輪換 gRPC 的 token

同一個檔可以同時有新舊兩行，所以不必有讀不到的空窗：

1. 加一行新的（新名字，例如 `research-2`），重啟 SYM。
2. 客戶端換成新的 token，從 access log 確認舊名字不再出現：`journalctl -u mftiko-sym --since -1h | grep '"name":"research"'`。
3. 刪掉舊的那行，重啟 SYM。

多個 replica 時每台都做同樣的改動。撤掉一個客戶端只做第 3 步。

### LISTEN 要直連 Postgres

`WatchChanges` 的來源是 Postgres 的 `NOTIFY sym_changed`（migration `0013`）。開了 gRPC 的 SYM 會另外開一條連線 `LISTEN sym_changed`，不在連線池裡（E22-D009、E22-D015）。

- **`DATABASE_URL` 要直連 Postgres，或經 session pooling。** 經 transaction pooling（pgbouncer 的 `pool_mode = transaction`）時 LISTEN 收不到任何通知：查詢都正常，只有串流永遠只有 snapshot。
- 在 `pg_stat_activity` 找得到它：

  ```sh
  psql "$DATABASE_URL" -c "SELECT pid, state, backend_start FROM pg_stat_activity WHERE application_name = 'mftiko-sym-hub'"
  ```

  每個開了 gRPC 的 SYM 一列。Postgres 的 `max_connections` 要多算這一條。
- 斷線時 SYM 以 100ms 起、加倍、最多 5 秒退避重連，log 是 `sym change listener`（warn）；重連後對 revision 前進的表補發，串流不關（E22-D015）。

### health 檢查

- `grpc.health.v1.Health/Check` **不要 token**（E22-D014），服務名空字串或 `mftiko.sym.v1.SymService`。探針用 `grpc_health_probe -addr <私有 IP>:7450`，或不裝工具，用 Connect 協議：

  ```sh
  curl -fsS -H 'Content-Type: application/json' -d '{}' http://<私有 IP>:7450/grpc.health.v1.Health/Check
  # {"status":"SERVING_STATUS_SERVING"}
  ```

- health 是靜態的：只說進程在聽，不看 Postgres 或 NATS。資料庫斷了，查詢回 `Unavailable`，health 仍是 `SERVING`。關閉時先轉 `NOT_SERVING`，進行中的呼叫最多等 10 秒。
- 要確認真的讀得到資料，帶 token 打一次 `Revisions`。grpcurl 經 reflection 拿 schema，reflection 也要 token，所以 grpcurl 連 health 也要帶：

  ```sh
  grpcurl -plaintext -H "authorization: Bearer $token" <私有 IP>:7450 mftiko.sym.v1.SymService/Revisions
  ```

- 驗收：`deploy/accept/accept.sh sym-grpc`（[deploy/accept/README.md](../deploy/accept/README.md)）。

## 監控與告警

依 [DECISIONS.md](DECISIONS.md) E12-D038–E12-D043（E12-10，#383）、E12-D062–E12-D066（#401）與 E12-D069–E12-D071（#403）。mftiko 只輸出自己的狀態。磁碟、CPU、記憶體用 node_exporter，不在 mftiko 裡。延遲是每台 STS 主機上的 `mftiko-latency-exporter`，見[延遲 exporter](#延遲-exporter)（E17-D001）。mftiko 不打 webhook，也不自己判斷門檻。規則是**範例**：`for` 與門檻由部署端決定。

`GET /metrics` 與 `HEAD /metrics` 在 API server，跟 `/healthz` 一樣不認證、不記稽核、不在 OpenAPI。靜態目錄裡若有一個叫 `metrics` 的檔，不會被這個路徑送出去。刮取不帶 bearer。

```yaml
scrape_configs:
  - job_name: mftiko-api
    honor_labels: true
    static_configs:
      - targets: ["api.example.invalid:8080"]
```

`honor_labels: true` 不能省：系列自己帶 `instance`（`md1`、`sts1` 這種 mftiko 的 instance）。省略時 Prometheus 把它改名成 `exported_instance`，`instance` 變成刮取目標的位址，告警與抑制就對不上 instance（E16-D031）。沒有 `instance` 的系列（`mftiko_region_available`、`mftiko_postgres_up`、`mftiko_account_key_old` 等）照樣拿到目標的位址。

| metric | 標籤 | 意義 |
|---|---|---|
| `mftiko_agent_up` | `instance`、`plane`、`region` | 該 region 第一次同步之後，`AgentRecord` 的 key 在就是 1。後來 region 過期仍維持，系列不會消失 |
| `mftiko_controller_leader` | `instance`、`region` | 同上，controller 的 `AgentRecord`（instance 是 `controller`） |
| `mftiko_worker_phase` | `instance`、`phase`、`plane`、`region` | `WorkerStatus.phase` 的數量。`STARTING`、`RUNNING`、`STOPPING`、`BACKOFF`、`EXITED`、`LOST` 連 0 都有；另外的非空 phase 也有 |
| `mftiko_worker_bus_up` | `instance`、`plane`、`region`、`worker` | md conn worker 的 NATS。`WorkerStatus` 有 type `bus_disconnected` 才有系列：status false 是 1，true 是 0。`worker` 是 `worker.key`。沒有這條的 worker（TD、STS）不出現。mftiko 不計時 |
| `mftiko_region_available` | `region` | 與 `/readyz` 同一個判斷：第一次同步完成，且 `LastContact` 沒有嚴格舊過 `unavailable_after`（預設 15 秒，E12-D040）。尚未同步是 0 |
| `mftiko_postgres_up` | 無 | 刮取當下 ping 稽核用的 Postgres 連線池。沒有池是 0。`/readyz` 仍不看 Postgres |
| `mftiko_account_key_old` | 無 | `accounts.key_version` 不是目前帳號金鑰的列數，含已軟刪除。刮取當下查。查不到就沒有樣本，沒有樣本不是 0。換鑰時等它回到 0（E21-D034）。不為它加告警 |
| `mftiko_registry_up` | 無 | API 沒有單一 registry 位址，這個 gauge 維持 0（E10-D122）。策略請求連不上仍是 `registry_unavailable` |
| `mftiko_artifact_pull_failing` | `instance`、`region`、`digest` | STS 的非 terminal session。這個 digest 有 `artifact_pull` condition 就是 1；有 session 引用、但沒有人失敗是 0。region 還沒第一次同步時不出現。MD、TD 不在這裡 |
| `mftiko_artifact_pull_fail_since_seconds` | `instance`、`region`、`digest` | 這個 digest 最早一筆 `artifact_pull` 的首次失敗時間，unix 秒。只在 failing 是 1 時出現 |

第一次同步之前，那個 region 的 agent、controller、worker 系列不出現（不是 0）。API 行程自己抓不到，看 Prometheus 的 `up`，不是 mftiko 的 gauge。

`WorkerStatus` 沒有 `PENDING`、`DEAD` 這兩個 phase。需求項目的狀態是另一個東西：`BACKOFF` 期間需求是 `PENDING`；政策放棄之後的 `EXITED` 對到 `DEAD`；`LOST` 維持最後一次的項目狀態。MD 行程內換 `conn_epoch`、TD 行程內 `DEGRADED`，都不改 `WorkerStatus` 的 phase，也不是 `DEAD`。md conn worker 的 NATS 斷線改的是 `conditions`，不是 phase，也不是 feed 的 `READY`。TD、STS 沒有 `mftiko_worker_bus_up`。API 不連 NATS，也不探測交易所。

範例規則在 [`deploy/dev/prometheus/mftiko.rules.yml`](../deploy/dev/prometheus/mftiko.rules.yml)，`make dev-up` 的 Prometheus 載入同一份，這裡不另外抄（E16-D022）。抓取設定在同一個目錄的 `prometheus.yml`；`job_name` 要是 `mftiko-api`，`MftikoAPIDown` 看的是它。`mftiko-latency` 是延遲 exporter，這份規則檔沒有它的告警（E17-D006）。檔裡的 `for` 一律 30 秒，好在 dev 上走通（E16-D024）。正式環境從下表的 `for` 開始調：

| 告警 | 正式環境的 `for` 起點 |
|---|---|
| `MftikoAPIDown`、`MftikoRegionUnavailable`、`MftikoControllerNoLeader` | 1m |
| `MftikoAgentDown`、`MftikoPostgresDown` | 2m |
| `MftikoWorkerLost`、`MftikoArtifactPullFailing` | 5m |
| `MftikoWorkerBackoff`、`MftikoDiskLow` | 10m |
| `MftikoWorkerExited` | 15m |
| `MftikoWorkerBusDown` | 15s |

Prometheus 與 Loki 的 ruler 送同一個 Alertmanager（E16-D008）。策略 log 的告警（R1、R2、R5）、Alertmanager 與 Discord 的設定見[策略 log 與告警](#策略-log-與告警)。

`MftikoArtifactPullFailing` 看的是 STS 拉 artifact 的結果（E12-D069）。`mftiko_registry_up` 維持 0，API 沒有單一 registry 位址可探（E10-D122）。`MftikoAgentDown` 與 `MftikoControllerNoLeader` 要求同一個 `region` 的 `mftiko_region_available == 1`，避免 region 分割時每一台都叫。`MftikoWorkerExited` 的 `for` 放長：短暫的 `EXITED` 是正常的，status 刪掉之後這個數回到 0；一直留著才對應需求 `DEAD`。`MftikoWorkerBackoff` 對應需求 `PENDING`。`MftikoWorkerBusDown` 的 `for` 起點 15 秒，與 `unavailable_after` 同一種寫法（E12-D040、E12-D064）。重連的 handler 一觸發，gauge 就回到 1，不等緩衝排空；訂單簿要幾秒才追上（E12-D065）。TD、STS 沒有這個系列。`MftikoDiskLow` 用的是 node_exporter，不是 mftiko 的 metric。

#385 的演練清單（實測留到那張票）對到的訊號：

| 演練 | 看哪裡 | 範例告警 |
|---|---|---|
| 輪換 md、td、sts 與 controller，含換版。worker 不斷，新 agent 收養 | 空窗時 `mftiko_agent_up` 或 `mftiko_controller_leader` 變 0，回來變 1。worker 的 phase 維持 `RUNNING` | `MftikoAgentDown`、`MftikoControllerNoLeader`（空窗長過 `for` 才響） |
| 殺 worker。照平面規則重啟，策略端的影響見 §9.5 | phase 離開 `RUNNING`。重啟退避是 `BACKOFF`（需求 `PENDING`）；政策放棄是 `EXITED`（需求 `DEAD`）；shim 不在、最後狀態留著是 `LOST` | `MftikoWorkerBackoff`、`MftikoWorkerExited`、`MftikoWorkerLost` |
| 重啟 agent 的 systemd unit。shim 與 worker 還在，新 agent 收養 | `WorkerStatus` 不綁 lease，phase 維持 `RUNNING`。`AgentRecord` 隨 term 消失，`mftiko_agent_up` 在空窗是 0 | `MftikoAgentDown` |
| 拔掉 agent 與 Postgres 之間 | API 仍連得到 Postgres 時，租約到期後 `mftiko_agent_up` 變 0，`mftiko_region_available` 維持 1。Postgres 停了，或 API 也連不到時，**每個** region 的 `mftiko_region_available` 一起變 0，agent 的 0 不另外叫 | `MftikoAgentDown` 或 `MftikoRegionUnavailable` |
| 拔掉 md conn worker 與 NATS | `mftiko_agent_up` 維持 1，phase 維持 `RUNNING`，feed ack 維持 `READY`。`mftiko_worker_bus_up` 變 0，恢復後回到 1。TD、STS 沒有這個系列。重連當下 gauge 就是 1，訂單簿要幾秒才追上 | `MftikoWorkerBusDown` |
| 拔掉交易所連線 | `mftiko_agent_up` 維持 1，phase 維持 `RUNNING`。行程內重連不改 `WorkerStatus` 的 phase，不是 `DEAD` | 不響 |
| 拔掉 controller 與遠端 region | controller 的 `AgentRecord` 在 home，`mftiko_controller_leader` 維持 1。API 到該 region 的 mirror 一起過期時 `mftiko_region_available` 變 0。只斷 controller、API 仍連得上時，這個 gauge 維持 1（W9：controller 維持現狀、不寫該 region） | `MftikoRegionUnavailable`（API 也看不到時）。只斷 controller 時不響 |
| Postgres 停機。API 照 E10-D080 降級，恢復後補上 | `mftiko_postgres_up` 變 0。`/readyz` 不變 | `MftikoPostgresDown` |
| registry 不可用時 spawn 新的 worker | 需求項目維持 `PENDING`（那是項目狀態，不是 `worker_phase`）。API 建立或列出策略回 `registry_unavailable`。`mftiko_registry_up` 維持 0 | 不另設 registry 告警 |
| 只有 STS agent 連不到 registry | 非 terminal 的 `SessionStatus` 有 `artifact_pull`，`mftiko_artifact_pull_failing` 是 1。`mftiko_registry_up` 維持 0 | `MftikoArtifactPullFailing` |
| 磁碟用量 | node_exporter 的檔案系統剩餘比例。mftiko 不輸出這項 | `MftikoDiskLow` |

## 延遲 exporter

依 [DECISIONS.md](DECISIONS.md) E17-D001–E17-D006（E17，#477、#506、#507）。每台 STS 主機一個 `mftiko-latency-exporter`。它 tail 各 session 的 `$MFTIKO_VOLUME_DIR/eventlog/*.mel`（PROTOCOL §12），用 `sdk/eventlog` reader 解框，在 `-metrics-addr` 上提供 `GET /metrics` 與 `HEAD /metrics`。不改 SDK，不碰下單與行情的熱路徑。沒開 event log 的 session 沒有 `eventlog/`，略過（E17-D005）。

範例告警先不做（E17-D006）。[`deploy/dev/prometheus/mftiko.rules.yml`](../deploy/dev/prometheus/mftiko.rules.yml) 沒有這些系列的規則。

### 跟 node_exporter、API `/metrics` 一起看

三個來源各看一件事，刮取時並存。exporter 不取代另外兩個（E17-D001）。

| 來源 | 看什麼 |
|---|---|
| node_exporter | 主機的磁碟、CPU、記憶體，以及行程自己的數字。mftiko 不輸出這些。範例 `MftikoDiskLow` 讀 node_exporter 的檔案系統剩餘比例。dev compose 不跑 node_exporter |
| API `GET /metrics` | 平台與 agent 的狀態（E12-D038）：agent 在不在、worker phase、region、Postgres。agent 不開 metric 端點 |
| `mftiko-latency-exporter` | 下面的延遲 histogram 與缺號 counter。手寫 Prometheus text，沒有 Go runtime，也沒有 process metric |

主機與行程的門檻仍放在 node_exporter 上。exporter 行程自己的 CPU、記憶體也看 node_exporter，不看它的 `/metrics`。

### 指標

E17-D003。標籤只有 `session_id`、`kind`、`outcome`（E17-D004），不放 symbol、order id。一個系列沒用到的標籤不出現。

| metric | 型別 | 標籤 | 意義 |
|---|---|---|---|
| `mftiko_md_hook_delay_seconds` | histogram | `session_id`、`kind` | md 收到到 hook 開始（`t_ns − recv_ns`）。`kind` 是 `md_feed` 或 `md_book` |
| `mftiko_hook_duration_seconds` | histogram | `session_id`、`kind` | hook 執行時間，輸入的 `t_ns` 到 `hook_end`。`kind` 是輸入的 kind |
| `mftiko_exch_hook_delay_seconds` | histogram | `session_id`、`kind` | `exch_ts_ns` 到 hook 開始。沒有 `exch_ts_ns` 的框不計。`kind` 是 `md_feed` 或 `md_book` |
| `mftiko_order_ack_seconds` | histogram | `session_id`、`outcome` | `order_call` 到 `order_reply`。`outcome` 是 `accepted` 或 `local_reject`（1xx） |
| `mftiko_order_exchange_seconds` | histogram | `session_id`、`outcome` | `order_call` 到以 `client_order_id` 對上的第一個交易所 `td_event`（`recv_ns`）。`outcome` 是 `new`、`accepted` 或 `rejected` |
| `mftiko_order_reply_total` | counter | `session_id`、`outcome` | 逾時或沒有 responder。`outcome` 是 `timeout` 或 `no_responders` |
| `mftiko_eventlog_rec_gap_total` | counter | `session_id` | `rec_seq` 缺號：寫入端丟掉，或檔在讀到之前被刪 |
| `mftiko_md_seq_gap_total` | counter | `session_id`、`kind` | 同一個 feed、同一個 `conn_epoch` 裡 envelope `Seq` 跳號。`kind` 是 `md_feed` 或 `md_book` |

跨主機拆段（`exch_ts → td_ts → recv_ns`）與 TD 送出到交易所不做，留給 E18。

Prometheus 另外加上 `job` 與 `instance`。`instance` 是刮取目標的位址，系列自己不帶 `instance`，所以這個 job 不要抄 API 的 `honor_labels: true`。有開 event log、紀錄裡真的有對應的框，`_count` 才有系列。沒有樣本的 family 仍有 `# HELP` 與 `# TYPE`。

行程重啟後從頭讀磁碟上還留著的檔，數字是那些檔的內容。比上一刮小的 counter，Prometheus 當成 reset。

### 權限

`eventlog/` 是 `0750`，`.mel` 是 `0640`（PROTOCOL §12）。建立它們的是 session worker，擁有者與 group 都是 `mftiko-sts`。目錄與檔的 group 讀取是開著的。

上層 `sessions/<id>/volume` 是 `0700`。STS agent 每次準備 session 都把它設回 `0700`（E09-D077），設在上面的 setgid 會被清掉。group 的執行位元不在 `volume/` 上，所以把另一個使用者加進 `mftiko-sts` 或 `mftiko-ops` 仍然走不進 `eventlog/`。exporter 以 `mftiko-sts` 跑，跟 worker 同一個使用者：用擁有者權限走進 `volume/`，讀 group 可讀的 `eventlog/`。不要為了 exporter 改 `volume/` 的 mode，下一輪 agent 會把它改回去。不要把 exporter 放進 `mftiko-ops`。那個 group 只讀 `${WORK_DIR}/log`（[Alloy 的權限](#alloy-的權限)）。

一期與策略相同，這個使用者讀得到 sts-agent 的祕密檔（E12-D004）。exporter 只開 `eventlog/`。

有開過 event log 的 session 時，用這個確認讀得到：

```sh
sudo -u mftiko-sts ls /var/lib/mftiko/sts-agent/sessions/*/volume/eventlog
```

### 部署

binary 在伺服器 tarball 的 `bin/mftiko-latency-exporter`（[release.md](release.md)）。`mftiko-eventlog` 仍不進 tarball，那是離線的 dump（PROTOCOL §12.7）。unit 是 [`deploy/systemd/mftiko-latency-exporter.service`](../deploy/systemd/mftiko-latency-exporter.service)。`mftiko-release switch` 會安裝它。重啟清單仍是 E12-D024 的那幾個，不含這個 unit：換版之後對已經 enable 的執行 `systemctl restart mftiko-latency-exporter`，否則跑著的還是換版前的 inode。

`-metrics-addr` 是 `host:port`。只收 loopback、link-local，或 RFC1918（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）。`0.0.0.0`、`::`、公網位址，以及 `100.64.0.0/10` 會讓行程退出，不聽 port。主機之間若只靠 tailscale 的 `100.64` 位址，要另有一個上面收的位址給它聽，而且跑 Prometheus 的主機要走得到那個位址。`-data` 與 STS agent 的 `-data` 是同一個目錄；unit 裡是 `/var/lib/mftiko/sts-agent`。沒有自己的狀態目錄。

設定只有位址，在 `/etc/mftiko/latency-exporter/env`（0600，root），變數 `MFTIKO_LATENCY_ADDR`。在每台 STS 主機上，以 root：

```sh
install -d -o root -g mftiko-sts -m 0750 /etc/mftiko/latency-exporter
umask 077
printf '%s\n' 'MFTIKO_LATENCY_ADDR=10.0.0.12:9095' >/etc/mftiko/latency-exporter/env
systemctl enable --now mftiko-latency-exporter
```

`10.0.0.12` 換成這台主機上、Prometheus 走得到的私有位址。port 自定；dev 用 9095。

聽的 port 只放行跑 Prometheus 的主機。明文 HTTP，一期不開 TLS，與 NATS 一樣只走私有網路或 VPN（E12-D052、E17-D006）。

Prometheus 在 API 那個 job 之外再加一個，不帶 bearer。每台 STS 主機一個 target。

```yaml
scrape_configs:
  - job_name: mftiko-latency
    static_configs:
      - targets: ["10.0.0.12:9095"]
```

`up{job="mftiko-latency"}` 是 Prometheus 自己的：exporter 起不來是 0。要不要為它告警由部署端定，repo 裡沒有範例。

確認：從 Prometheus 那台 `curl -fsS http://10.0.0.12:9095/metrics`，看得到 `# TYPE mftiko_md_hook_delay_seconds histogram`。開了 event log 的 session 跑過、紀錄裡有對應的框之後，PromQL 查得到 `_count`。

### dev

`make dev-up` 加一個 `latency` 服務，跟 sts1 一樣以 nobody（65534）跑，唯讀掛同一份 volume。`-metrics-addr` 是該容器在 compose 網路上的私有位址（`172.16.0.0/12` 裡的一個），port 9095 不對主機發布。Prometheus 的 job `mftiko-latency` 刮 `latency:9095`。查詢走 Prometheus 的 UI，`http://127.0.0.1:9090`。

沒有 feeds、沒有 accounts 的 session 會跑起來（[上傳資料 artifact](#上傳資料-artifact) 的 dev）。`examples/strategies/hello` 在 params 是空的時候，`OnInit` 直接返回，不訂行情、不下單。開了 event log 就有 hook 的 histogram。md 與 order 的系列要紀錄裡真的有那些框。

CLI 的 context 與 `mftiko login` 見 [cli.md](cli.md)。dev 給腳本用的 token 在 `deploy/dev/data/api/token`。

```sh
make dev-up
make migrate-up
make build
bin/mftiko-pack -bin bin/linux/examples/hello -name hello -repo 127.0.0.1:5000/strategies/hello -tag dev -plain-http
```

`eventlog.yaml`：

```yaml
name: eventlog
sts_instance: sts1
strategy:
  repository: registry:5000/strategies/hello
  ref: dev
params: {}
event_log:
  enabled: true
  keep_mb: 1
restart:
  mode: never
```

```sh
bin/mftiko session create -f eventlog.yaml --wait running
# 等過一次刮取（dev 15 秒），再查 hook 的 histogram：
curl -fsSG http://127.0.0.1:9090/api/v1/query --data-urlencode 'query=mftiko_hook_duration_seconds_count'
bin/mftiko session end <session_id> --wait --yes
```

`keep_mb: 1` 比 volume 上限小。`params: {}` 是空的物件，平台不解讀。

## 策略 log 與告警

依 [DECISIONS.md](DECISIONS.md) E16-D001–E16-D005、E16-D008–E16-D011、E16-D020–E16-D035（E16，#476）。phase 1 只收 STS session worker 的 stderr，文件稱「策略 log」（E16-D001）。Loki、Alloy、Alertmanager 由部署端安裝與維運，mftiko 不打包、不發佈。範例設定就是 `make dev-up` 跑的那幾個檔，這裡不另外抄（E16-D002、E16-D022）。告警響了怎麼處理見 [runbook §3.13](runbook.md#313-策略-log-的告警)。

### 架構

1. shim 把 session worker 的 stderr 寫到 `${WORK_DIR}/log/sts/{h}.stderr`。同一個 session 的每個 incarnation 都寫同一個檔，一個檔就是一個 session（[log 在哪裡](#log-在哪裡)）。
2. 每台 STS 主機的 Alloy 以 glob `/var/lib/mftiko/sts-agent/log/sts/*.stderr` 找檔，新的 session 自動接上，推到 Loki（E16-D003）。只收 `*.stderr`：輪替出來的 `*.stderr.N` 是同樣的行換了檔名，收了會重複。Alloy 每 `sync_period`（範例 1s）才發現新的檔；在那之前就輪替掉的第一個檔不進 Loki（E16-D038）。在追的檔輪替時，Alloy 先讀完舊檔才換到新檔，不漏。stdout 是策略自己的資料，不收。不是 JSON 的行照收，例如 shim 的 `[mftiko-shim] …` 與 Go 的 panic。
3. Loki 的 ruler 評估 R1、R2、R5，成立的送到 Alertmanager。
4. Prometheus 的 `mftiko_*` 告警（[監控與告警](#監控與告警)）送到同一個 Alertmanager（E16-D008）。
5. Alertmanager 分組、抑制，送到 Discord（[Discord](#discord)）。dev 送到假接收端（E16-D021）。

stream label 是 `host`、`region`、`plane`（`sts`）、`instance`（STS instance），加上 Alloy 給的 `filename`（E16-D004）。`region`、`instance` 要和 `mftiko_*` 的同名標籤一樣，Alertmanager 才對得上。

| 規則 | 告警 | 響的時候 |
|---|---|---|
| R1 | `MftikoStrategyLogError` | 有 warn 以上的行（`warn`、`error`、`fatal`、`panic`） |
| R2 | `MftikoStrategyLogCrash` | 有不是 JSON 的 `panic: `、`fatal error: `，或 shim 丟掉輸出時寫的 `[mftiko-shim] N bytes of … lost here`。shim 在每個 incarnation 開頭寫的那一行不算 |
| R5 | `MftikoStrategyOverloaded` | 有 SDK 以 info 寫的 `hook exceeded 100ms` 或 `td buffer full`。R1 看不到這兩種 |

- 三條都是 `count_over_time(… [5m]) > 0`：最後一行之後，條件還成立 5 分鐘。告警依 `region`、`instance`、`filename` 分；R1、R5 的行有 `session_id` 時也帶上，R2 的行不是 JSON，沒有（E16-D029）。
- annotation `logs` 是查 log 的方法：有 `session_id` 時是 `mftiko session logs <session_id> --stream stderr --tail 50`，沒有時是[從 filename 查回 session](#從-filename-查回-session)的 Loki 查詢。通知不帶 log 的內文，也不帶數值（E16-D009、E16-D010）。
- `MftikoAgentDown` 響的期間，同一個 `region`、`instance` 的 `MftikoStrategy*` 不送（`inhibit_rules`，E16-D030）。agent 不在時 worker 照跑、照寫 log；這段期間的策略錯誤，要等 agent 回來之後規則仍成立才送。
- 策略卡住或死掉就不再寫 log，這三條不會響。那一段由 `MftikoWorkerBackoff`、`MftikoWorkerExited`、`MftikoWorkerLost` 負責（E16-D008）。

### 主機

- 每台跑 STS agent 的主機一個 Alloy（主機 A、B，E16-D003）。
- Loki 與 Alertmanager 在主機 A（home region）。主機 B 的 Alloy 經私有網路推到主機 A 的 Loki（E16-D011）。
- Loki 的 HTTP 埠（範例是 3100）只開給跑 Alloy 的主機。推送與查詢是同一個埠：運維在主機 A 上查，或經 SSH 轉發。Alertmanager（範例是 9093）沒有認證，同樣只走私有網路。
- 主機沒有雲端防火牆時，在主機 A 以 nftables 自己的 table 放行（E16-D038）。Loki 的 `server.http_listen_address` 設成私有位址；gRPC（9096）設 `127.0.0.1`。tailscale 會重排自己的 iptables chain，規則不要插在 `INPUT` 裡；自己的 table 掛在 input hook、priority 比 filter 早，drop 就是最終結果。以 systemd 的 oneshot unit 在開機時 `nft -f` 載入：

  ```
  table inet mftiko_loki
  delete table inet mftiko_loki
  table inet mftiko_loki {
  	set alloy {
  		type ipv4_addr
  		elements = { 100.64.0.1, 100.64.0.2 }   # 主機 A 自己與每台跑 Alloy 的主機
  	}
  	chain input {
  		type filter hook input priority -10; policy accept;
  		tcp dport 3100 ip saddr @alloy accept
  		tcp dport 3100 drop
  	}
  }
  ```

  開頭兩行讓同一個檔可以重複載入：`nft -f` 在一個交易裡換掉整個 table。加一台 Alloy 主機就改 `elements` 再 `nft -f` 一次。
- 一期不開 TLS，與 NATS、session log 端點相同（E12-D052、E14-D001）。

### Alloy 的權限

Alloy 以自己的使用者（以下寫作 `alloy`）經 group `mftiko-ops` 讀 log，不用 root（E16-D003）。前提是部署時已照[權限](#權限)把 `${WORK_DIR}/log` 改成 `mftiko-ops` 並加上 setgid；`mftiko-release` 不做這一步。每台 STS 主機，以 root：

```sh
chgrp mftiko-ops /var/lib/mftiko/sts-agent/log
chmod 2750 /var/lib/mftiko/sts-agent/log
usermod -aG mftiko-ops alloy
systemctl restart alloy                                # 行程重啟才拿到新的 group
sudo -u alloy ls -l /var/lib/mftiko/sts-agent/log/sts/  # 讀得到，檔的 group 是 mftiko-ops
```

- setgid 只管之後建立的。chgrp 之前就有的 `log/sts/` 與檔仍是原本的 group，Alloy 讀不到：`chgrp -R mftiko-ops /var/lib/mftiko/sts-agent/log && chmod g+s /var/lib/mftiko/sts-agent/log/sts`。
- v0.4.0 與更早的 agent 與 shim 每次啟動都 chmod `log/sts/`，agent 不在 `mftiko-ops`，Linux 因此清掉 setgid，之後的檔是 agent 的 group（E16-D036）。升級之後照上一條補一次。
- worker 與 agent 不用加進 `mftiko-ops`。
- Grafana 官方的 `.deb` 安裝時會把 `alloy` 加進 `adm` 與 `systemd-journal`，讀得到 `/var/log` 與 journal。只要讀策略 log 就拿掉：`gpasswd -d alloy adm && gpasswd -d alloy systemd-journal`，再確認 `id alloy` 只剩 `alloy`、`mftiko-ops`（E16-D038）。`.deb` 第一次安裝不 enable 也不啟動 `alloy`，設定與 group 都好了再 `systemctl enable --now alloy`。
- dev 的 sts1 以 nobody 跑，Alloy 以 `473:65534`（image 裡的 `alloy` 使用者加上 nobody 的 group）跑，一樣以 group 讀（E16-D027）。

### 範例設定

檔在 [`deploy/dev`](../deploy/dev)（E16-D022）。正式環境要改的：

| 檔 | 正式環境要改的 |
|---|---|
| [`alloy/config.alloy`](../deploy/dev/alloy/config.alloy) | `__path__` 不用改：unit 的 `-work-dir` 與 dev 都是 `/var/lib/mftiko/sts-agent`。`host` 改成主機名（可用 `constants.hostname`）。`region`、`instance` 改成這台 STS agent 的：`instance` 是 env 的 `MFTIKO_INSTANCE`，`region` 是 `mftiko instance list` 的 `REGION`。`loki.write` 的 `url` 改成主機 A 的私有位址，例如 `http://loki.example.invalid:3100/loki/api/v1/push`。`sync_period` 保持 1s：比它長，一開始就寫很快的 session 可能在被發現之前就輪替掉第一個檔 |
| [`loki/mftiko.rules.yml`](../deploy/dev/loki/mftiko.rules.yml) | `for`（dev 30s）、窗口 `[5m]` 與門檻 `> 0` 由部署端定（E12-D039）。一行讓條件成立一個窗口那麼久，所以 `for` 要短於窗口，否則只有一行時永遠不響。要多幾行才叫，就提高門檻 |
| [`loki/loki.yaml`](../deploy/dev/loki/loki.yaml) | 儲存的目錄（`common.path_prefix` 以下）放到主機 A 的資料磁碟。`limits_config.retention_period`（dev 24h，[Loki 的保留期](#loki-的保留期)）。`ruler.alertmanager_url` 指到主機 A 的 Alertmanager，`ruler.evaluation_interval`（dev 15s，Loki 預設 1m）。規則檔放在 `ruler.storage.local.directory` 底下租戶的目錄；auth 關著時租戶是 `fake`，dev 掛在 `/etc/loki/rules/fake/`。`discover_service_name: []` 保留，stream label 才只有上面那幾個。`ruler.external_url` 設成 Grafana 的網址、`ruler.datasource_uid` 設成 Grafana 裡 Loki datasource 的 uid：通知的 `Source` 連結才打得開 Explore 並選好 Loki。沒設時連結是 `/explore?…` 的相對路徑（E16-D038） |
| [`alertmanager/alertmanager.yml`](../deploy/dev/alertmanager/alertmanager.yml) | receiver 換成 Discord（[下面](#discord)）。`group_wait`（dev 10s，Alertmanager 預設 30s）。`group_interval` 5m、`repeat_interval` 4h 是放寬過的起點，一個策略一直寫 error 時不洗版（E16-D009）。`inhibit_rules` 照抄 |
| [`prometheus/`](../deploy/dev/prometheus) | `mftiko_*` 的規則與刮取，見[監控與告警](#監控與告警)。`mftiko-latency` 的 target 見[延遲 exporter](#延遲-exporter)。`alerting` 指到主機 A 的 Alertmanager |

### 在已經有 log 的主機加上 Alloy

Alloy 第一次看到一個檔，從頭讀。檔裡的舊行以讀到的時間進 Loki，所以 R1、R2、R5 會為很久以前的行響，Discord 跟著洗版。STS 主機已經跑過 session 時，先把現有的 `*.stderr` 記成讀到檔尾，再啟動 Alloy（E16-D038）：

```sh
# 以 root，alloy 還沒啟動；HOST、INSTANCE、REGION 與 config.alloy 的 host、instance、region 相同
POS=/var/lib/alloy/data/loki.source.file.sts/positions.yml
install -d -o alloy -g alloy -m 0750 "$(dirname $POS)"
{
  echo "positions:"
  for f in /var/lib/mftiko/sts-agent/log/sts/*.stderr; do
    [ -e "$f" ] || continue
    printf '  ? path: %s\n    labels: '"'"'{host="%s", instance="%s", plane="sts", region="%s"}'"'"'\n  : "%s"\n' \
      "$f" "$HOST" "$INSTANCE" "$REGION" "$(stat -c %s "$f")"
  done
} > $POS && chown alloy:alloy $POS
systemctl enable --now alloy
```

- 目錄名是 `loki.source.file` 元件的 id（`loki.source.file "sts"`）。`labels` 要和 `path_targets` 去掉 `__path__` 之後的 label 一字不差，依 key 排序，否則 Alloy 當成新的檔、從頭讀。
- 記下之後才寫的行不會漏：Alloy 從記下的位置讀起。之後新的 session 的檔照樣從頭讀。
- 不用 `tail_from_end = true`：它也套用在之後新的檔上。Alloy 每 `sync_period` 才發現新檔，session 一開頭的幾行（例如 `init failed`）會被跳過。

### 從 filename 查回 session

檔名的 `{h}` 是 `WorkerHash("sts/<session_id>")`，反推不回 session（E16-D004）。告警帶 `session_id` 時，直接跑 `logs` 那一條命令。只有 `filename` 時（R2，或行裡沒有 `session_id`）：

- **Loki**（spec 刪掉之後也查得到，直到 Loki 的保留期）：`{filename="<filename>"} |= "[mftiko-shim]"`，就是 annotation `logs`。shim 在每個 incarnation 開頭寫一行 `[mftiko-shim] <時間> worker sts/<session_id> incarnation <n>`，所以查詢的時間範圍要涵蓋 session 開始或重啟的時候。在 Grafana 的 Explore 貼上這個查詢，或在主機 A：

  ```sh
  curl -sG http://127.0.0.1:3100/loki/api/v1/query_range --data-urlencode since=168h \
    --data-urlencode 'query={filename="<filename>"} |= "[mftiko-shim]"' | grep -o 'worker sts/[^ ]*' | sort -u
  ```

- **主機上**（檔還在時）：`grep -h '^\[mftiko-shim\] .* worker ' <filename>*`，含輪替出來的檔。
- **API**（spec 還在時）：`mftiko session list -o json` 裡 `logs.stderr` 等於這個 `filename` 的那一筆，例如 `mftiko session list -o json | jq -r --arg f '<filename>' '.items[] | select(.logs.stderr == $f) | .id'`。

### Discord

用 Alertmanager 內建的 `discord_configs`，不另做轉接（E16-D009）。dev 沒有 Discord，`make dev-alert-smoke` 只送假接收端（E16-D034）。

1. 在 Discord 頻道設定的「整合」建立一個 webhook，複製它的 URL。URL 是祕密：拿到就能往頻道發訊息。
2. 在主機 A 以 root 寫進檔：0600，屬 Alertmanager 的使用者（以下寫作 `alertmanager`），不進 repo。從 stdin 讀，URL 不進 shell 的歷史。換 URL 也照這三行：

   ```sh
   (umask 077 && tr -d '\n' >/etc/alertmanager/discord-webhook.new)   # 貼上 URL，Enter，Ctrl-D
   chown alertmanager /etc/alertmanager/discord-webhook.new
   mv /etc/alertmanager/discord-webhook.new /etc/alertmanager/discord-webhook
   ```

3. Alertmanager 的設定。route 與 `inhibit_rules` 同 dev 的檔，只換 receiver，`group_wait` 用 Alertmanager 的預設：

   ```yaml
   route:
     receiver: discord
     group_by: [alertname, instance, filename]
     group_interval: 5m
     repeat_interval: 4h
   receivers:
     - name: discord
       discord_configs:
         - webhook_url_file: /etc/alertmanager/discord-webhook
   inhibit_rules:
     - source_matchers: ['alertname="MftikoAgentDown"']
       target_matchers: ['alertname=~"MftikoStrategy.*"']
       equal: [region, instance]
   ```

4. 檢查設定，再 reload。改了設定或 webhook 的檔之後都要 reload：

   ```sh
   amtool check-config /etc/alertmanager/alertmanager.yml
   curl -fsS -X POST http://127.0.0.1:9093/-/reload
   ```

   reload 失敗時 Alertmanager 繼續用原本的設定，`curl` 以非 0 結束，Alertmanager 的 log 有原因。
5. 確認：送一則測試告警，頻道收到 `[FIRING:1] MftikoDiscordTest`。它沒有後續就自己解除。

   ```sh
   amtool --alertmanager.url=http://127.0.0.1:9093 alert add alertname=MftikoDiscordTest instance=test region=test
   ```

Discord 的訊息用 Alertmanager 預設的範本：告警名稱、label 與 annotation（`summary`、`logs`）。規則不放 log 的內文，訊息裡就沒有（E16-D010）。

### Loki 的保留期

- 由部署端設：`limits_config.retention_period`，並開 `compactor.retention_enabled`，否則 Loki 不刪（dev 24h，E16-D011、E16-D024）。
- 和 session 的[保留期](#保留期)是兩回事。spec 刪掉時，STS 只刪主機上的檔（E10-D016），Loki 裡的副本留到 Loki 自己的保留期。反過來，Loki 已經刪掉的行，spec 還在時仍可以 `mftiko session logs` 讀，只是主機上的檔有[輪替](#輪替)的上限。
- 策略的 stderr 集中存進 Loki，可能留得比主機上的檔久。策略不要把祕密寫進 log，例如 `InitPayload.nats` 的 seed（PROTOCOL §6.1，E16-D011）。

### dev 與 smoke

- `make dev-up` 跑 Alloy、Loki、Prometheus、Alertmanager 與假接收端 `mftiko-webhook-dev`，也跑 `mftiko-latency-exporter`（[延遲 exporter](#延遲-exporter)）。每則通知（含 resolved）是 `deploy/dev/data/webhook/received.jsonl` 的一行（E16-D021）。Loki 在 `http://127.0.0.1:3100`，Alertmanager 在 `http://127.0.0.1:9093`。dev 的 `md1`、`td1` 沒有跑，`MftikoAgentDown` 對它們一直響（E16-D029）。
- `make dev-alert-smoke`（先 `make dev-up`、`make migrate-up`）以 repo 的 `examples/strategies/conform` 開三個 session，讓 R1、R2、R5 各響一則：確認假接收端收到、照 `logs` 查得回 session。R2 的那一行是 smoke 附加到 session 的 stderr 的，不是真的 panic。接著停掉 sts1，確認 Alertmanager 有 `MftikoAgentDown{instance="sts1"}`、三則策略告警被它抑制、假接收端收到它，最後把 sts1 啟動回來（E16-D032–E16-D035）。約兩分鐘。
- 它會停 sts1 約一分鐘，sts1 有跑著的 session 時不跑。上一次停 sts1 的 `MftikoAgentDown` 還沒送出 resolved 時，先等它，最多 6 分鐘。通過時刪掉自己的 session，失敗時留著並印出 id。

## 上傳資料 artifact

依 [PROTOCOL.md](PROTOCOL.md) §8.4 與 [DECISIONS.md](DECISIONS.md) E15-D001–E15-D011（E15-07，#452）。解開上限見 E15-D012–E15-D016（E15-08，#453）。預訓練模型這類檔案（`.pt`、`.pth`、`.pkl`）以資料 artifact 交給 session，唯讀，不用重 build 策略 image。故障處理在 [runbook §3.11](runbook.md#311-input-拉取失敗)。

### 流程

1. 準備一個目錄，例如 `./model/`。目錄本身不進路徑：`./model/model.pt` 解開後是 `$MFTIKO_INPUT_DIR/<name>/model.pt`。
2. `mftiko-pack data` 推上去。stdout 只有 manifest digest，stderr 是 entry 數與解開前後的大小：

   ```sh
   mftiko-pack data -dir ./model -repo registry.example/data/model -tag v1
   ```

   `-tag` 選填，digest 不受它影響。同一個目錄重推得到同一個 digest，registry 上已有的 blob 不重傳。`mftiko-pack` 隨 CLI 的 release tarball 發佈（[cli.md](cli.md)）。
3. session 檔加上 `inputs`。`digest` 只收 digest，不收 tag：

   ```yaml
   inputs:
     - name: model                          # ^[a-z0-9][a-z0-9_-]{0,63}$；策略以這個名字找目錄
       repository: registry.example/data/model
       digest: sha256:…                     # mftiko-pack data 印出的
   ```

4. `mftiko session create -f session.yaml --wait running`。API 建立時讀 manifest：repository 不在 `allow`、不是資料 artifact、超過 `max_input_bytes`，都是 400 `validation_failed`（CLI exit 10），`errors[].path` 指到 `/inputs/<i>/repository` 或 `/inputs/<i>/digest`。
5. 策略在 `OnInit` 讀：Go 是 `ctx.InputDir("model")`，Python 是 `ctx.input_dir("model")`。

### 格式與目錄

- 格式見 PROTOCOL §8.4：manifest 的 `artifactType` 是 `application/vnd.mftiko.data.v1`，一層 tar+gzip，config 沒有 `source`。用 `mftiko-pack data` 推，不要手組 manifest。
- STS 在 worker 啟動之前拉下並解到 `${DATA}/sessions/<session_id>/inputs/<name>/`，也就是 worker 的 `$MFTIKO_INPUT_DIR/<name>/`。每個 input 都就緒才啟動 worker。
- 檔案 0444、目錄 0555，屬 STS agent 的使用者（E09-D075）。**唯讀只是權限位元**：worker 與 agent 是同一個使用者，自己 `chmod` 就改得回來，以 root 跑時完全不擋。要寫的東西寫 `$MFTIKO_VOLUME_DIR`。
- symlink：相對且留在目錄內的照原樣存，解開後仍是 symlink。絕對路徑或含 `..` 的 symlink、socket、device、fifo、`.wh.*` 讓 `mftiko-pack data` 在送出任何請求前失敗；`-L` 改存 symlink 指到的內容（E15-D004）。
- session 結束後 STS 刪掉 inputs 目錄（[保留期](#保留期)）。registry 上的 artifact 不動。

### 上限

| | 預設 | 誰檢查 | 要調整 |
|---|---|---|---|
| 壓縮後（config 加層） | 1 GiB | `mftiko-pack data -max-bytes`、API 的 `max_input_bytes`、STS 的 `-max-artifact-bytes` | 三個一起調 |
| 解開後 | 4 GiB | `mftiko-pack data -max-unpacked-bytes`、STS 的 `-max-unpacked-bytes`（`MFTIKO_MAX_UNPACKED_BYTES`） | 兩個一起調。省略或 0 是 4 GiB |
| entry 數 | 100,000，目錄也算 | `mftiko-pack data -max-unpacked-files`、STS 的 `-max-unpacked-files`（`MFTIKO_MAX_UNPACKED_FILES`） | 兩個一起調。省略或 0 是 100,000 |

- 權重檔幾乎壓不動，實際上以壓縮後的 1 GiB 為準。
- 解開上限跟著部署走。`mftiko-pack data` 與 STS 要一起調，否則大於 4 GiB 的資料推不出去（E15-D015）。rootfs 與每個 input 各自比、不加總。負值讓 STS 不啟動，也讓打包失敗。超過是 `INIT_FAILED`、reason `artifact_unsafe_layer`。API 不下載層，也不檢查解開後大小（E15-D016）。
- STS 的 `-max-artifact-bytes` 與策略 image 共用（E09-D013）。systemd unit 沒有帶這個旗標，要調就用 drop-in 覆寫 `ExecStart`。API 的 `max_input_bytes` 比 STS 的大時，太大的 input 建立會成功，到 STS 才以 `artifact_too_large` 失敗。

### 帳密與 HTTP

- **推的人：** `mftiko-pack` 讀 `~/.docker/config.json`（`DOCKER_CONFIG` 可換目錄）。先 `docker login <host>`。
- **讀的人有兩個：** API 建立時讀 manifest（API 設定的 `registry_creds`），STS 拉層（`MFTIKO_REGISTRY_CREDS`）。兩份 `config.json` 都要能讀這個 host（E10-D123、E10-D128）。API 讀得到、STS 讀不到時，建立成功，session 以 `artifact_unauthorized` 失敗。
- **走 HTTP 的 host：** API 的 `plain_http_hosts`、STS 的 `MFTIKO_PLAIN_HTTP_HOSTS`、`mftiko-pack data -plain-http`，三處都要有（E10-D124）。

### allow

- input 的 repository 與策略一樣，必須在 API 的 `allow` 內（E15-D007，修改 E10-D122）。
- STS 的 `MFTIKO_STS_DATA_REPOSITORY`（`state_out` 推到這裡）也要在 `allow` 內，否則下一個 session 以 `state_out` 接手時建立會被擋。慣例是 `allow` 同時列 `<host>/strategies/` 與 `<host>/data/`，`deploy/accept` 就是這樣設。

### dev

`make dev-up` 跑 controller 與 `sts1`（E15-10），沒有 feeds、沒有 accounts 的 session 會真的跑起來。`md1`、`td1` 不跑，帶 feeds 或 accounts 的 session 停在等依賴；那種用 `deploy/accept`。

- registry 在主機上是 `127.0.0.1:5000`，在 compose 裡（API 與 `sts1` 看到的）是 `registry:5000`。從主機推用前者，session 檔寫後者。內容相同，digest 相同。dev 的 `allow` 是整個 `registry:5000`。
- `sts1` 在 Linux 容器裡跑 worker，所以策略要是 Linux 的 binary。`make dev-up` 把 `examples/strategies/` 建成 Linux 版放在 `bin/linux/examples/`。
- `sts1` 以 `nobody` 跑，input 的 0444、0555 擋得住寫入。
- `mftiko session logs` 在 dev 可用：API 與 `sts1` 共用 `deploy/dev/data/api/log-token`。

以 `examples/strategies/inputs` 為例。它在 `OnInit` 比對 params 裡的 sha256，並確認寫入被拒：

```sh
make dev-up
make migrate-up   # 第一次，或有新的 migration 時
make build        # bin/mftiko、bin/mftiko-pack
bin/mftiko-pack -bin bin/linux/examples/inputs -name inputs -repo 127.0.0.1:5000/strategies/inputs -tag dev -plain-http
bin/mftiko-pack data -dir ./model -repo 127.0.0.1:5000/data/model -tag v1 -plain-http   # 印出 sha256:…
shasum -a 256 model/model.pt                                                               # 給 params
```

`inputs.yaml`，CLI 的 context 與 `mftiko login` 見 [cli.md](cli.md)（dev 的 token 在 `deploy/dev/data/api/token`）：

```yaml
name: inputs
sts_instance: sts1
strategy:
  repository: registry:5000/strategies/inputs
  ref: dev
params:
  input: model
  sha256:
    model.pt: "<shasum 的結果>"
inputs:
  - name: model
    repository: registry:5000/data/model
    digest: sha256:…                       # mftiko-pack data 印出的
restart:
  mode: never
```

```sh
bin/mftiko session create -f inputs.yaml --wait running
bin/mftiko session logs <session_id> --stream stderr
# {"level":"info","component":"strategy","hook":"OnInit","input":"model","files":1,"message":"inputs"}
bin/mftiko session end <session_id> --wait --yes
```

sha256 寫錯時，session 以 `failed` 結束，last exit 是 `init_failed`，reason 指出哪個檔案不符。`make dev-down` 保留資料，`make dev-up` 之後可以照樣重跑。完整路徑另有 `accept.sh e2e cli inputs`（[deploy/accept/README.md](../deploy/accept/README.md)）。

### 容量

資料 artifact 一期不刪（E10-D017）：上傳的模型與 `state_out` 都留在 registry，每個版本都累積。要清理在 registry 端做；先確認沒有還在的 session 引用那個 digest（`mftiko session show <id>` 的 spec 列出 `inputs`）。

## 保留期

session 的東西分兩段清，比照 `docker rm`（E10-D016）：

1. **session 結束（terminal）之後**：STS agent 推完 `state_out`（volume 是空的則立刻），只刪 volume 與 inputs。log、`terminal.json`、incarnation key 與 `sessions/<session_id>/` 留著，所以結束之後在 console 還找得到 log，主機上也讀得到。
2. **spec 被刪之後**：STS agent 刪掉 `terminal.json`、這個 session 的 log 檔（含輪替出來的與 `.shim.log`）、incarnation key，最後是整個 `sessions/<session_id>/`。agent 每輪 reconcile 都會檢查，重啟之後也清得掉。

spec 什麼時候被刪，只由 API 決定（W5，E10-D017）：

- **預設 7 天**，從 terminal 的 `SessionStatus.updated_at` 起算。設定在 API 的部署設定 `retention`（Go duration，例如 `"168h"`）。
- 每個 API 副本每 30 秒的 reconcile 都會掃一次，過期的就刪 spec 與 status；多個副本重複刪除沒有影響（E10-D083）。刪除前先把 `session_records` 那一列關掉，Postgres 不可用時這一輪不刪（E10-D080）。
- 想早點清：對 terminal 的 session 呼叫 `DELETE /api/v1/sessions/{id}`，立即刪除。非 terminal 的回 409，要先 `POST /api/v1/sessions/{id}/end`。
- 刪除寫進 `audit`。spec 刪掉之後，`/session-records` 仍查得到這個 session 的紀錄。

**所以一個 session 的 log 在主機上最多留到「結束 + 保留期 + 一輪 reconcile」**。需要留得更久，在保留期內自行複製。

不隨 spec 刪除的：

- registry 上的資料 artifact（`state_out` 與[上傳的 input](#上傳資料-artifact)）一期不刪，新的 session 可以用 digest 接手；容量由運維管理（E10-D017）。
- `audit` 的列一期不刪（E10-D010）。
- Loki 裡策略 stderr 的副本，留到 Loki 自己的保留期（[Loki 的保留期](#loki-的保留期)，E16-D011）。

## 舊驗收庫補記 schema_migrations

依 [DECISIONS.md](DECISIONS.md) E12-D031（E12-13，#391）。`accept.sh up` 從空資料庫呼叫 `mftiko-migrate up`，不再讀 `accept_migrations`。只給開發用的資料庫，不在 [runbook](runbook.md) 裡（E12-D060）。

空的資料庫不要做這段，直接 `mftiko-migrate up`（或 `make migrate-up`）。

開發用的資料庫若已經被舊的 `accept.sh` 套過 `migrations/0001`–`0005`，而 `schema_migrations` 還沒有這些列，手動插入一次，再跑 `mftiko-migrate up` 套更新的檔案。`sha256` 是該 `.up.sql` 原始位元組的 SHA-256（小寫十六進位）。填錯會讓下一次 `up` 停住、不套任何新檔。

在 repo 根目錄（macOS 沒有 `sha256sum` 時，把下面的 `sha256sum` 換成 `shasum -a 256`）：

```sh
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
  -v sha1="$(sha256sum migrations/0001_history.up.sql | awk '{print $1}')" \
  -v sha2="$(sha256sum migrations/0002_symbol.up.sql | awk '{print $1}')" \
  -v sha3="$(sha256sum migrations/0003_audit.up.sql | awk '{print $1}')" \
  -v sha4="$(sha256sum migrations/0004_session_records.up.sql | awk '{print $1}')" \
  -v sha5="$(sha256sum migrations/0005_session_records_final.up.sql | awk '{print $1}')" <<'SQL'
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    name       TEXT NOT NULL,
    sha256     TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL
);
INSERT INTO schema_migrations (version, name, sha256, applied_at) VALUES
    (1, 'history', :'sha1', now()),
    (2, 'symbol', :'sha2', now()),
    (3, 'audit', :'sha3', now()),
    (4, 'session_records', :'sha4', now()),
    (5, 'session_records_final', :'sha5', now());
SQL
mftiko-migrate up
```

`:'sha1'` 這類是 psql 的字串引用，不要改成把雜湊拼進 SQL。舊的 `accept_migrations` 可以留著，`mftiko-migrate` 不讀它。


## 永久退役一個 instance

步驟見 PROTOCOL §3.7（E12-D033–E12-D037）。這一節不在 testnet 上演練；演練是 #385。

1. 確認角色是現在這份部署的：`mftiko-store roles -in <部署 JSON> -apply -secrets /etc/mftiko/pg`。重跑是安全的，權限整份換成現在的。agent 讀不到 `/mftiko/v1/retired/{inst}` 就不參選（E25-D016）。
2. 停掉並取消開機啟動，讓 `AgentRecord` 消失：`systemctl disable --now <unit>`。unit 仍是 `Restart=always`；只 `stop` 的話 systemd 會把它拉起來。等 `mftiko instance show <inst>` 的 agent 不在。
3. `mftiko instance retire <inst>`。確認之後才送。`AgentRecord` 還在是 exit 13，`agent record is present`，什麼都沒寫。agent 不在時再執行一次仍成功。
4. controller 看到 `/retired/{inst}` 之後：STS 上還沒結束的 session，`SessionDemand.end_reason` 寫成 `instance_retired`，再依 N4 的順序刪 MD、TD 需求與指派，`algo_id` 放開。MD、TD 不再接受新指派；已經指派出去的 session 不因此改判 `invalid_spec`。
5. `mftiko-store clean -in <部署 JSON> <inst>`。它刪掉這個 instance 自己寫的 key，並刪掉它的 Postgres 角色。spec、demand、account、scope 與 `/retired/{inst}` 留著。沒有退役，或 agent 還在，就停下來，什麼都不刪。
6. 刪掉 `/etc/mftiko/pg/<inst>` 與該主機的 `/etc/mftiko/<服務>/env`。這個名字留在部署 JSON 裡，`roles -apply` 看到它已退役，不會再給它角色。
7. 這個名字不能再用。同名 agent 看到 marker 就退出，不參選。

## 開啟自訂 MD

讓一個 MD instance 能跑 session spec 的 `sources`（E24-D002）。沒做的 instance 只跑內建，宣告的 feed 回 `sources_not_enabled`；內建不受影響。

1. **產生金鑰。** 對既有的 NATS 目錄再跑一次 `mftiko-nats-dev -out <目錄> -md-inst <inst>`。既有的金鑰沿用，多出 `keys/md-source-<inst>.nk`，account JWT（`resolver/<account>.jwt`）多一把 scoped signing key。
2. **換 account JWT。** 把 `resolver/<account>.jwt` 裝到 NATS 主機的 resolver 目錄，重啟 nats-server。NATS 是 core pub/sub，重啟期間的行情與訂單事件會漏，各 client 自己重連；挑沒有 session 在跑的時候做。
3. **裝金鑰。** `keys/md-source-<inst>.nk` 放到 MD 主機的 `/etc/mftiko/md-agent/source-signing.nk`，0600、屬 `mftiko-md`。
4. **設定並重啟 md-agent。** 拉下來的自訂 artifact 放在 `/var/lib/mftiko/md-agent/declared/`，帳密用同一份 `MFTIKO_REGISTRY_CREDS`。env 加上 `MFTIKO_NATS_ACCOUNT` 與 `MFTIKO_MD_SOURCE_KEY=/etc/mftiko/md-agent/source-signing.nk`，`systemctl restart mftiko-md-agent`。正在跑的內建 worker 被收養，不會重啟。
5. **檢查。** `mftiko-nats-dev -check -out <目錄> -url <NATS>` 會簽兩個假的 source，確認它們發不出內建、彼此、別的 instance 的行情，也不能下單。

這把金鑰外洩時，拿到的人能冒充這個 instance 的自訂 MD，碰不到內建行情與帳號。換金鑰：刪掉 `keys/md-source-<inst>.nk` 再從第 1 步做起；用舊金鑰連著的 worker 在 NATS 重啟後連不回來，重啟那些 worker 才會拿到新憑證。

## 開啟自訂 TD

讓一個 TD instance 能跑帳號上宣告的 `worker`（E24-D023）。沒做的 instance 只跑內建，帶 `worker` 的帳號回 `workers_not_enabled`；內建不受影響。

**先想清楚誰寫的程式會在這裡跑。** 宣告的 worker 與 td-agent 是同一個使用者 `mftiko-td`，讀得到 `/etc/mftiko/td-agent/` 的 seal key 與 NATS signing key，等於這個 instance 上**每一個**帳號的憑證與下單權，不只它自己那個帳號（E24-D026）。只給自己團隊審過的程式用；要隔開的話，另開一個 TD instance，只放那些帳號。

1. **設定並重啟 td-agent。** env 加上 `MFTIKO_TD_DECLARED_WORKERS=true`，registry 走 plain HTTP 的話再加 `MFTIKO_PLAIN_HTTP_HOSTS`，`systemctl restart mftiko-td-agent`。正在跑的 worker 被收養，不會重啟。artifact 放在 `/var/lib/mftiko/td-agent/declared/`，帳密用同一份 `MFTIKO_REGISTRY_CREDS`。
2. **宣告。** `mftiko account create|update … -worker`，見 [cli.md「用自己的 TD」](cli.md#用自己的-td)。NATS 不用動：每個帳號本來就有自己的一份憑證。

換版時看 session 的 DEPENDENCIES：`ready` 而 REASON 是 `worker_update: …`，表示舊的還在跑、新的還沒準備好。

| `worker_update:` 之後 | 意思 | 怎麼辦 |
|---|---|---|
| `artifact_pulling` | 正在拉 | 等 |
| `artifact_unavailable` | registry 連不上，會一直重試 | 修 registry |
| `artifact_not_found`、`artifact_unauthorized` | registry 沒有這個 digest，或帳密不對 | 修好之後它自己會再試（最長隔 1 分鐘），或把 `worker` 指到別的 digest |
| 其他 `artifact_…` | 這個 digest 不能在這台主機跑 | 換一個 digest |

這段期間舊的若當掉，會以舊的版本重拉。例外是 td-agent 在這段期間重啟過：它不知道舊的是什麼程式，只能讓它繼續跑；當掉之後就要等新的準備好，帳號會離線。所以看到 `worker_update` 時先修好它，再重啟 td-agent。

關掉開關並重啟 td-agent，會停掉所有自訂的 worker，交易所上的單不動。

## 驗收

`deploy/accept/accept.sh e2e main` 會走完一次：session RUNNING 時在主機上找到 log，檢查目錄 0750、檔案 0640；結束之後 log 還在；保留期（驗收設成 1 分鐘）過後 spec 被刪，log 也被清掉。見 [deploy/accept/README.md](../deploy/accept/README.md)。`accept.sh e2e cli logs` 經 CLI 讀、追蹤、匯出 log，跨過 STS agent 重啟，並讓輸出輪替出 gap（E14-08）。
