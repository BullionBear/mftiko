# Runbook（一期）

依 [DECISIONS.md](DECISIONS.md) E12-D059–E12-D061（E12-11，#384）、E12-D066（#401）、E12-D071（#403）、E12-D074（#405）、E16-D032–E16-D035（E16-04，#484）與 E22-D007、E22-D009、E22-D014、E22-D015（E22-08，#555）。一期的常見操作與故障處理，照順序做。每一項先寫**告警**與**先看**，再寫**做**與**確認**。長的程序在 [operations.md](operations.md) 與 [release.md](release.md)，這裡連過去，不重抄；那邊是參考，這裡是入口。

告警名稱是 [operations.md「監控與告警」](operations.md#監控與告警)的範例規則（E12-10），策略 log 的告警（`MftikoStrategy*`）在[「策略 log 與告警」](operations.md#策略-log-與告警)（E16）。`for` 與門檻由部署端決定。

## 0. 共通

**主機。** 主機 A：NATS、Postgres、SYM、API、console、controller、三種 agent，以及 Postgres 各角色的密碼（`/etc/mftiko/pg/`）與備份。主機 B 是遠端 region：只有 sts-agent，直接連主機 A 的 Postgres。以下命令都以 root 執行；沒寫主機的就是主機 A。

**看狀態。**

| 要看什麼 | 怎麼看 |
|---|---|
| 告警與 gauge | Prometheus 的 `mftiko_*`（[metric 表](operations.md#監控與告警)）；API 本身是 `up{job="mftiko-api"}` |
| API 是否就緒 | `curl -fsS http://<api>/readyz`：200 是 store 同步且不過舊 |
| instance 與 agent | `mftiko instance list`、`mftiko instance show <inst>`（`AGENT`、`EPOCH`、`RELEASE`、`HOST`，以及 `WORKERS` 的 phase 與 incarnation、`DEMANDS`） |
| session | `mftiko session list`、`mftiko session show <id>`（phase、reason、log 的主機與路徑） |
| 服務 | `systemctl status <unit>`、`systemctl show -p NRestarts,ActiveState <unit>`、`journalctl -u <unit> --since -15min` |
| worker 的輸出 | STS session 的 stdout、stderr：`mftiko session logs <id>`、`mftiko session export-logs <id>`（旗標見 `mftiko help session`）。shim 與 MD、TD 仍是主機上的 `${WORK_DIR}/log/{plane}/{h}.stdout`、`.stderr`、`.shim.log`（[log 在哪裡](operations.md#log-在哪裡)） |
| 策略 log 與它的告警 | Loki 的 `{filename="…"}`，spec 刪掉之後也查得到；Alertmanager 的 UI（範例 `:9093`）看哪些告警響著、哪些被抑制（[策略 log 與告警](operations.md#策略-log-與告警)） |
| 控制面的 store | `mftiko-store status`、`mftiko-store get <key 或以 / 結尾的前綴>`，`DATABASE_URL` 是擁有者的（[看 store](operations.md#看-store)） |

**不要做的事。**

- **不要 `systemctl kill` agent。** 它殺整個 cgroup，worker 一起死。只停 agent 用 `systemctl stop`、`restart`（[systemd](operations.md#systemd)）。
- **不要手動改 `/mftiko/v1/` 底下的 key。** 每個前綴只有一個寫入者（PROTOCOL §3.2 W1）。例外只有本文件與 operations.md 寫出來的步驟（`mftiko-store` 的 `clean`、`restored`）。也不要用 SQL 改 `cp` 底下的表。
- **不要讓兩個 controller 同時跑**（E12-D044、E13-D038）。
- **還原 Postgres 之後，不要直接啟動 agent。** 先 `mftiko-store restored`，再結束備份之後已經結束的 session，否則它們會重新啟動並繼續交易（[還原](operations.md#還原)）。
- **不要手動強制 SYM refresh。** 活躍表是空的 feed 在 SYM 啟動時自己補一次（E12-D073）。`mftiko-md-accept refresh` 只給驗收，不是部署步驟。

## 1. 告警對照

| 告警 | 先看 | 處理 |
|---|---|---|
| `MftikoAPIDown` | `systemctl status mftiko-api` | [§3.9](#39-api-不在) |
| `MftikoRegionUnavailable` | Postgres；API 主機到它的網路。每個 `region` 會一起響 | [§3.5](#35-網路斷了)、[§3.6](#36-postgres-停機) |
| `MftikoAgentDown` | `instance`、`plane`；該主機的 unit。響的期間，同一個 `region`、`instance` 的 `MftikoStrategy*` 被抑制 | [§3.2](#32-agent-不在) |
| `MftikoControllerNoLeader` | 主機 A 的 `mftiko-controller` | [§3.3](#33-controller-沒有-leader) |
| `MftikoWorkerBackoff` | `instance`、`plane`；worker 的 stderr | [§3.1](#31-worker-被殺退避或放棄) |
| `MftikoWorkerExited` | 同上 | [§3.1](#31-worker-被殺退避或放棄) |
| `MftikoWorkerLost` | 同上，加上該主機有沒有重開 | [§3.1](#31-worker-被殺退避或放棄)、[§3.4](#34-主機重開) |
| `MftikoPostgresDown` | 主機 A 的 Postgres | [§3.6](#36-postgres-停機) |
| `MftikoArtifactPullFailing` | `instance`、`region`、`digest`。該 STS 主機到 repository host 的網路，以及 `MFTIKO_REGISTRY_CREDS` | [§3.7](#37-registry-不可用) |
| `MftikoDiskLow` | `df -h`；`${WORK_DIR}/log`、`/var/lib/postgresql`、`/var/backups` | [§3.8](#38-磁碟快滿) |
| `MftikoStrategyLogError` | `session_id`（沒有時 `filename`）；annotation `logs` | [§3.13](#313-策略-log-的告警) |
| `MftikoStrategyLogCrash` | `filename`；annotation `logs` 的 Loki 查詢 | [§3.13](#313-策略-log-的告警) |
| `MftikoStrategyOverloaded` | `session_id`（沒有時 `filename`）；annotation `logs` | [§3.13](#313-策略-log-的告警) |
| 不響，但交易所或 NATS 斷了 | worker 的 stderr | [§3.5](#35-網路斷了) |
| 不響，但 session `failed`、reason 是 `artifact_*`、incarnation 0 | `mftiko session show <id>` 的 spec `inputs`；STS 的 `input rejected` | [§3.11](#311-input-拉取失敗) |
| 不響，但 session `failed`、reason 是 `deps_timeout` | `mftiko session show <id>` 的 dependencies：`pending` 那一項的 provider 與 reason。TD 帳號的 `starting: <原因>` 是 account worker 在 Start 一直失敗的錯誤（E06-D042、E06-D043）；同一行也在該 TD 主機 worker 的 stderr（`dial`、`recon`） | 依原因處理：交易所拒絕的 subscribe 或 recon 是 adapter 的問題，開票附上 reason |
| 不響，但 `mftiko session logs` exit 22 `logs_unavailable`，console 顯示「目前讀不到 log」 | 該 STS 的 agent 與 `log endpoint` 那一行 | [§3.12](#312-讀不到-session-log) |

## 2. 例行操作

### 2.1 換版

告警：空窗長過 `for` 時 `MftikoAgentDown`、`MftikoControllerNoLeader`。worker 不中斷（`KillMode=process`，新 agent 收養）。

從還有 etcd 的版本換上來，改照[從 etcd 換到 Postgres](operations.md#從-etcd-換到-postgres)。從還以 token 登入 console 的版本換上來，`switch` 之前先建好使用者（[release.md](release.md#換到以帳號密碼登入的版本)）。

1. **兩台都先 fetch、install**，這一步不動任何行程：

   ```sh
   mftiko-release fetch <tag> && mftiko-release install
   ```

   第一次部署用 tarball 裡的 `bin/mftiko-release`；之後用 `/opt/mftiko/current/bin/mftiko-release`。

   **`dd73a2d` 與更早的 `mftiko-release` 把裝好的 release 留成 0700**，服務的使用者執行不了，`switch` 之後每個 unit 都 `Permission denied`（E12-D076）。從這種版本換版時，install 用新版 tarball 裡的 `bin/mftiko-release`；已經裝好的就 `chmod 0555 /opt/mftiko/releases/<tag>`。確認：`ls -ld /opt/mftiko/releases/<tag>` 是 `dr-xr-xr-x`。

2. **先主機 A，再主機 B**：`mftiko-release switch <tag>`。它先 `mftiko-migrate up`，失敗就什麼都不動；再裝 unit、換 `current`，依序重啟 SYM、md.fetch、API、controller、md、td、sts agent（[release.md](release.md#mftiko-release)）。主機 B 的 `DATABASE_URL` 指到主機 A 的 Postgres。
3. **確認**，每台 switch 之後：
   - `mftiko-release list` 的 `current` 是新版。
   - 每個 unit `systemctl show -p NRestarts` 不再增加。agent 的 log 有 `shims adopted`，沒有 `stale_epoch`。
   - `mftiko_agent_up`、`mftiko_controller_leader` 回到 1；`mftiko_worker_phase{phase="RUNNING"}` 的數量跟換版前一樣。
   - `mftiko instance show <inst>` 的 `RELEASE` 是新版。
   - SYM 啟動後一分鐘內 `symbol_active` 有列（E12-D074）。主機 A 用 `/etc/mftiko/sym/env` 的 `DATABASE_URL`，不要印出這條 URL：

     ```sh
     psql "$DATABASE_URL" -c 'SELECT venue, category, count(*) FROM symbol_active GROUP BY 1, 2'
     ```

     有列即可，不要再手動 refresh。已有列的 feed 重啟後仍照抖動間隔，這裡看到的是原本的列。

### 2.2 回退

`mftiko-release rollback`，先回退出問題的那台。它把 `current` 指回上一版、裝回上一版的 unit、照同一順序重啟。**不降 schema**：migration 只做向後相容的新增，舊版照樣能跑（E12-D024）。回到還有 etcd 的版本不能只用這一步，照[那一節的回退](operations.md#回退)。上一版已被 gc 掉時會拒絕：改用 `fetch`、`install`、`switch` 舊的 tag。確認同 §2.1 第 3 步。

### 2.3 重啟一個 agent 或 controller

例如改了 env 或祕密之後（E12-D004）。

```sh
systemctl restart mftiko-<md|td|sts>-agent      # 或 mftiko-controller
```

- agent：舊 agent 停下時放掉租約，`AgentRecord` 立刻消失；新 agent 當選後收養 shim（`shims adopted`），worker 的 phase 維持 `RUNNING`。
- agent 被 SIGKILL（或 OOM）時沒有放掉：systemd 立刻拉起來，但新 agent 要等舊的租約過期，最多 15 秒才收養。testnet 實測 9–15 秒（E12-D077）。
- controller：新的當選、重新 list 之後只改有差異的需求（N6），不先刪光。
- 確認：`NRestarts` 不增加（手動的 `restart` 不算進去；增加表示新行程起來之後又退出了），`mftiko_agent_up` 或 `mftiko_controller_leader` 回到 1。

### 2.4 Postgres 備份

控制面的狀態在 Postgres，備份是必要的（[備份](operations.md#備份)）。排程由部署端安排。

- 例行確認：最新一份在預期的時間內，而且已經複製到另一台主機。`pg_restore -l <檔案> | grep -c .` 有內容才算數。
- `/etc/mftiko/pg/` 不在 `pg_dump` 裡，另外備份。帳號金鑰與 TD 私鑰也另外備份，而且不能跟它放在一起。

### 2.5 Postgres 角色的密碼

`mftiko-store passwd -secrets /etc/mftiko/pg <角色>`，接著改該服務的 env，`systemctl restart`（[輪換密碼](operations.md#輪換密碼)）。agent 停著的時候 worker 照跑。

### 2.6 其他祕密的輪換

規則是 E12-D004：**在原地改寫檔案，路徑不變，再重啟 unit。** worker 拿到的是路徑，重連時讀到新內容。

| 祕密 | 檔案 | 重啟 |
|---|---|---|
| NATS 的 user creds | `/etc/mftiko/md-agent/nats.creds`、`/etc/mftiko/sym/nats.creds`（0600，屬該服務的使用者） | `systemctl restart mftiko-md-agent`、`mftiko-sym`。worker 照跑，下次重連用新的 |
| registry 的帳密 | `MFTIKO_REGISTRY_CREDS` 指的同一份 `config.json`（0600）。多個 host 各做一次 `docker login <host>`，寫進這份檔的 `auths` | 該 agent，或 API（`registry_creds`） |
| 某個人的登入密碼 | 不是檔案。知道舊密碼在 console 的 Settings 改；忘記了在主機上 `mftiko-user set <名字>` | 不用重啟。那個人在其他地方全部登出，見[登入與使用者](operations.md#登入與使用者) |
| 交易所的 API key | 不是檔案。console 的帳號頁勾「更換憑證」，或 `mftiko account update <api_id> -key-file … -secret-file …` | API 不用重啟。用這個帳號的 account worker 會重啟，新連線完成前它的單會失敗（E10-D034）。換完在帳號頁看 API key 的頭尾與「Credentials changed」，Audit 也有一列（E21-D088） |
| 在 console 發的 token | 不是檔案。Settings 的「Access tokens」：發新的、換掉程式的設定、撤銷舊的 | 不用重啟 API，見[給程式用的 token](operations.md#給程式用的-token) |
| OAuth 的 client secret | `/etc/mftiko/api/env` 的 `MFTIKO_GOOGLE_CLIENT_SECRET`、`MFTIKO_DISCORD_CLIENT_SECRET` | `mftiko-api`。已登入的不受影響 |
| API 的帳號金鑰 | `/etc/mftiko/api/env` 的 `MFTIKO_ACCOUNT_KEYS` | `mftiko-api`。所有 replica 同一份。步驟見 [§2.6.1](#261-輪換-api-的帳號金鑰)。備份要跟 Postgres 分開，見 [operations.md](operations.md#api-的帳號金鑰)。整把遺失要重新輸入帳號（E21-D003） |
| Postgres 擁有者的密碼 | API 的 `MFTIKO_POSTGRES_DSN`、SYM 與 `mftiko-release` 的 `DATABASE_URL` | 先在 Postgres 改密碼，再改 env、重啟 `mftiko-api`、`mftiko-sym`。agent 用自己的角色，見 [§2.5](#25-postgres-角色的密碼)。中間的空窗長過 `for` 時 `MftikoPostgresDown` 會響 |
| session log 的 token | API 的 `/etc/mftiko/api/log-token`；每台 STS 的 `/etc/mftiko/sts-agent/env` 的 `MFTIKO_LOG_TOKEN_SHA256` | 先每台 `mftiko-sts-agent`，再每個 `mftiko-api`。中間讀 log 是 `logs_unavailable`。步驟見 [輪換 token](operations.md#輪換-token) |
| SYM gRPC 的 token | `/etc/mftiko/sym/grpc-tokens`（0600，`mftiko-sym`），一行一個 `name token` | `mftiko-sym`。新舊兩行可以並存：先加新的、重啟，客戶端換完再刪舊的、重啟。每次重啟會結束 `WatchChanges`，客戶端重連。步驟見 [輪換 token](operations.md#輪換-grpc-的-token) |

- 先寫到同一個目錄的 `<路徑>.new`（`install -m 0600 -o <使用者> <新檔> <路徑>.new`），再 `mv <路徑>.new <路徑>`。rename 是原子的；先刪再建的話，worker 剛好重連時會讀不到。
- 一期不在 runbook 裡：NATS 的 account signing key（要同時改 NATS server 的 account 設定）。見 E12-D060。
- TD 的 seal key：E21 之後換一把新的、重啟 td-agent，API 從 Postgres 重封該 instance 的副本（E21-D038）。備份、遺失與第一次採信的檢查見 [operations.md「祕密的備份與還原」](operations.md#祕密的備份與還原)。

### 2.6.1 輪換 API 的帳號金鑰

格式與產生見 [operations.md](operations.md#systemd)。所有 replica 同一份 `MFTIKO_ACCOUNT_KEYS`（E21-D020、E21-D032）。整把遺失仍要重新輸入帳號（E21-D003）。

1. 產生一把新的 32-byte 金鑰，版本號用還沒出現過的。把它放在第一個，舊的每一把照原樣留在後面。每個 replica 寫同一串。整份 `/etc/mftiko/api/env` 先寫成同目錄的 `env.new`（0600，使用者 `mftiko-api`），再 `mv`（上一節的原子改名）。不要只寫這一行，檔裡還有其他變數。

   ```sh
   openssl rand -base64 32 | tr -d '\n'
   ```

   把輸出接在 `v<版本>:` 後面。例如原本是 `v1:<既有的 standard base64>`，新的就是 `v2:<上面的輸出>,v1:<既有的 standard base64>`。不要把真實金鑰寫進文件或票。

2. 重啟每一台 `mftiko-api`。新的寫入用新版本。舊密文仍解得開，因為舊版本還在同一串。還沒重啟的 replica 沒有新鑰，不會把新版本改回去。不要讓兩台 replica 的第一把金鑰不同、又都解得開兩邊，否則會互相改寫、停不下來。

3. 等每一台都重啟完，再等每一台的 `mftiko_account_key_old` 是 0（含已軟刪除）。沒有這個樣本不是 0；先看 `mftiko_postgres_up`。log 訊息是 `account key re-encrypt`，`remaining` 是還差幾列，`old` 是 `版本=筆數`。這段重加密不改 `revision`、`updated_at`、`account_replicas.sealed_credentials`，也不改 store 裡的帳號。若 gauge 一直大於 0：`old` 還列著正要拿掉的版本，就是還有列沒換成目前金鑰。同一則 log 沒有在變、又有 warn `account credentials were not re-encrypted`，那些 `api_id` 的密文解不開，重新輸入該帳號後才會離開 gauge。沒有這則 warn、版本又還在盒子裡，就是還沒跑完。

4. 拿掉不再需要的舊版本（加密用的那把維持第一個），再把每一台 API 重啟一次。

**舊版本拿太早。** 那些列的 `key_version` 不在盒子裡，不會被改寫，gauge 停在大於 0，`old` 仍列出那個版本。把該版本放回任意位置（不一定第一）再重啟，下一輪會改完。不放回去的話，`accounts` 裡的 AEAD 解不開；封給 TD instance 的副本沒動，那些帳號照跑。之後要解開 AEAD 再重封的操作做不到，重新輸入該帳號的憑證。整把金鑰都沒了，與 E21-D003 相同。

密文壞掉或 associated data 對不上：每個 `api_id` 記一次 warn，不印密文。重啟會再試一次。仍解不開就重新輸入憑證。

### 2.7 instance 增減

- **新增：** 部署 JSON 加上 instance → [建立角色](operations.md#建立角色) → 把 DSN 寫進該服務的 env → 重啟 API 與 controller（它們啟動時才讀部署 JSON）→ 啟動該 unit。
- **永久下線：** [永久退役一個 instance](operations.md#永久退役一個-instance)，照七步做。重點：`systemctl disable --now`（只 `stop` 會被拉起來），等 agent 不在才 `mftiko instance retire`。名字不能再用。

### 2.8 推一個新策略

- 推到 `allow` 列出的 host 與路徑（E10-D119、E10-D122）。repository 是完整的 `host/path`。單獨的 `*` 表示任何 host 上的任何路徑。
- 不用重啟 API。`mftiko strategy list <repository>` 列出 tag。建立 session 時讀 manifest，`kind` 必須是 strategy（E10-D120）。
- 不在 `allow`：`validation_failed`。該 host 連不上，或帳密被拒：`registry_unavailable`（見 [§3.7](#37-registry-不可用)）。
- 多個 host 的帳密寫進同一份 Docker `config.json`。對每個 host 各做一次 `docker login registry.example`（換成那個 host），它把該 host 的 `auths` 加進同一個檔。沒有列出的 host 匿名。公開 image 不用帳密。API 的 `registry_creds` 與 STS 的 `MFTIKO_REGISTRY_CREDS` 指這份檔（E10-D123、E10-D128）。

### 2.9 上傳一個模型或其他資料

- 流程、上限、帳密與 `allow` 在 [operations.md「上傳資料 artifact」](operations.md#上傳資料-artifact)：`mftiko-pack data` 推一個目錄，把印出的 digest 寫進 session 檔的 `inputs`，`mftiko session create -f`。
- input 的 repository 要在 `allow` 內，與策略相同（E15-D007）。API 的 `registry_creds` 與 STS 的 `MFTIKO_REGISTRY_CREDS` 都要能讀那個 host。
- 不用重啟 API 或 agent。確認：session `running`；策略自己的 log（`mftiko session logs <id>`）。

### 2.10 從還有 etcd 的版本升級

照[從 etcd 換到 Postgres](operations.md#從-etcd-換到-postgres)。更早的版本（`v0.6.0` 與更早，帳號還只在 etcd）要先升到最後一個有 etcd 的版本，步驟在那個版本的 runbook §2.10。

## 3. 故障處理

### 3.1 worker 被殺、退避或放棄

告警：`MftikoWorkerBackoff`、`MftikoWorkerExited`、`MftikoWorkerLost`。

**先看：** `mftiko session show <id>` 或該 instance 的 `mftiko_worker_phase`；worker 的 `.stderr` 與 `.shim.log` 最後幾行。

| phase | 意思 | 會自己恢復嗎 | 做 |
|---|---|---|---|
| `BACKOFF` | 進程結束了，退避後再拉（需求是 `PENDING`） | 會 | 看 stderr 為什麼一直結束；一直退避就是 worker 或設定的問題 |
| `EXITED`（一直留著） | 政策放棄了（需求是 `DEAD`） | 不會 | 修好原因後，讓需求方重放：STS 是 end 再重建 session；MD、TD 的需求由 controller 依 session 重新推導 |
| `LOST` | shim 不見了，沒有結束紀錄 | MD、TD 會照政策重拉；STS 不會 | 見下 |

- **STS 的 session `FAILED`、`shim_lost`** 不會重啟（E09-D070）：agent 無法確認舊進程已經結束，重啟可能兩個實例同時下單。先在該主機確認舊進程真的不在（`ps -u mftiko-sts -f`），再 `mftiko session end <id>`（若尚未 terminal）並重建。
- **STS 的 `restart_limit`**：`window_s` 內重啟太多次。修好原因再重建 session。
- **STS 的 `no_beat`（`HUNG`）**：worker 沒有心跳被 SIGKILL，照重啟政策處理。看 stderr 為什麼卡住。
- 策略端看到的影響見 PROTOCOL §9.5。
- 確認：phase 回到 `RUNNING`，告警解除；`EXITED` 的 status 刪掉之後數量回到 0。

### 3.2 agent 不在

告警：`MftikoAgentDown`（同 region 的 `mftiko_region_available` 是 1）。

1. 該主機 `systemctl status mftiko-<plane>-agent`、`journalctl -u … --since -15min`。
2. 依 log：
   - **連 Postgres 時認證失敗**（`password authentication failed`）：env 的 DSN 與角色的密碼不一致，通常是[輪換密碼](operations.md#輪換密碼)沒做完。主機 A 的 `/etc/mftiko/pg/<角色>` 是主本。
   - **`may not`、`permission denied`**：角色表不是這份部署的。重跑 `mftiko-store roles -apply`（[建立角色](operations.md#建立角色)）。
   - **`stale_epoch`**：有更新的 term，或 Postgres 從備份還原後沒有往前跳。還原過就停掉所有服務，照 [還原](operations.md#還原)第 3 步補做；否則找出另一個在跑的同名 agent（同一個 instance 不能在兩台跑）。
   - **log 說這個 instance 已退役**：`/retired/{inst}` 在，agent 照設計不參選、退出（PROTOCOL §3.7）。`systemctl disable --now`。
   - **連不上 Postgres**：見 [§3.5](#35-網路斷了)、[§3.6](#36-postgres-停機)。
   - **unit 是 inactive**：有人 `stop` 了，`systemctl start`。
3. worker 在 agent 不在時照跑；agent 回來後收養。STS 的 agent 不在時：
   - 同一個 `region`、`instance` 的 `MftikoStrategy*` 不送（E16-D030）。策略照寫 log，agent 回來之後規則仍成立的才送。這段期間要看策略的 log，在 Loki 查（[§3.13](#313-策略-log-的告警)）。
   - `mftiko session logs` 經 agent 讀，讀不到（[§3.12](#312-讀不到-session-log)）。用 Loki 或 SSH 讀檔。
4. 確認：`mftiko_agent_up` 是 1，log 有 `shims adopted`。

### 3.3 controller 沒有 leader

告警：`MftikoControllerNoLeader`。

1. 主機 A `systemctl status mftiko-controller`、`journalctl -u mftiko-controller --since -15min`。
2. 依 log：
   - **兩個 controller**：另一台也在跑 `mftiko-controller` 就停掉那台（`systemctl disable --now`）。
   - **剛被 SIGKILL 過**：最多等 15 秒，舊的租約過期才當選。`mftiko-store status` 看誰持有、還有多久。
   - **Postgres 認證或連線**：同 §3.2。
3. controller 不在時需求原樣保留（N6），MD、TD、STS 照舊；只是新的 session 不會被指派。
4. 確認：`mftiko_controller_leader` 是 1，`NRestarts` 不再增加。

### 3.4 主機重開

告警：重開期間 `MftikoAgentDown`（或 `MftikoRegionUnavailable`，Postgres 在那台時）；之後可能 `MftikoWorkerLost`。

- 重開會結束 shim 與 worker：沒有東西可以收養。
- 所有 unit 都 `WantedBy=multi-user.target`、`Restart=always`，開機後自己起來。確認 `systemctl is-enabled` 是 enabled：`systemctl list-units 'mftiko-*' postgresql nats`。
- **MD、TD：** 依需求重新 spawn，incarnation 加一（E06-D004）。ack 在 worker `RUNNING` 之前是 `PENDING`。
- **STS：** 還沒 terminal 的 session 依需求重新 spawn，已經 terminal 的不動（E12-D061：#385 演練確認）。`mftiko instance show <inst>` 的 `WORKERS` 看 incarnation 是否加一。
- Postgres 在這台時，先等 `pg_isready`，再看 agent。
- 確認：`mftiko_agent_up` 回到 1，`mftiko_worker_phase{phase="RUNNING"}` 回到重開前的數量，`MftikoWorkerLost` 解除。

### 3.5 網路斷了

| 斷的是 | 看得到的 | 自己恢復嗎 | 做 |
|---|---|---|---|
| agent ↔ Postgres | 租約到期後 `MftikoAgentDown`（API 仍連得到 Postgres） | 會：連回來後重新參選、收養 | 修網路。worker 照跑 |
| API ↔ Postgres | `MftikoRegionUnavailable`（每個 region）、`MftikoPostgresDown`，`/readyz` 503 | 會 | 修網路。agent 的 0 不另外叫 |
| controller ↔ Postgres | `MftikoControllerNoLeader` | 會 | controller 失去 term，需求維持原樣（W9、E13-D006）。修網路 |
| md conn worker ↔ NATS | `mftiko_worker_bus_up` 變 0，`MftikoWorkerBusDown`（範例 `for: 15s`）。`mftiko_agent_up` 維持 1，phase 維持 `RUNNING`，feed ack 維持 `READY`。TD、STS 沒有這個系列 | 會。重連 handler 一觸發 gauge 回到 1，不等緩衝排空。訂單簿要幾秒才追上 | 修網路。看 conn worker 的 stderr。斷線期間策略收不到行情 |
| worker ↔ 交易所 | 不響。行程內重連（MD 的 `conn_epoch`、TD 的 `DEGRADED`），不是 `DEAD` | 會 | 看 worker 的 stderr 與交易所狀態 |

- 斷線不需要重啟任何服務。重啟反而讓 agent 失去 term，worker 還是照跑。
- 確認：`mftiko_region_available`、`mftiko_agent_up` 回到 1；md conn worker 的 `mftiko_worker_bus_up` 回到 1。TD、STS 沒有 bus 這個訊號。

### 3.6 Postgres 停機

告警：`MftikoPostgresDown` 與每個 region 的 `MftikoRegionUnavailable`，之後 `MftikoControllerNoLeader`。`/readyz` 是 503。

- **控制面停住，資料面照跑。** 超過租約的時間（15 秒），agent 與 controller 失去 term，一直重試。已經在跑的 worker、行情與下單不受影響。
- **這段期間 worker 死了不會重啟**，也不能建立、結束或刪除 session：API 回 503 `region_unavailable`。`session list` 照常讀 API 的副本，標成不新鮮；`account list`、`record list` 回 503 `storage_unavailable`。
- **要緊急停掉一個策略**，只能到它的主機上處理：`ps -u mftiko-sts -f` 找到 worker，送 SIGTERM。Postgres 回來之後再 `mftiko session end <id>`，否則 agent 會照重啟政策再拉起來。
- SYM 也用這個 Postgres（`DATABASE_URL`），看 `journalctl -u mftiko-sym`。gRPC 的查詢回 `Unavailable`，health 仍是 `SERVING`（E22-D014）；`WatchChanges` 不關，恢復後補發（[§3.14](#314-sym-的-grpc-讀不到)）。
- `mftiko-release switch` 會在 migrate 失敗，不要在這時候換版。
- 做：`systemctl status postgresql`、`journalctl -u postgresql`；磁碟滿見 [§3.8](#38-磁碟快滿)。恢復後不用重啟任何服務。資料毀損就照 [§3.10](#310-postgres-的資料壞了)。
- 確認：`mftiko_postgres_up`、`mftiko_region_available`、`mftiko_agent_up` 都是 1；`mftiko-store status` 的每個 instance 都有人持有。

### 3.7 registry 不可用

告警：`MftikoArtifactPullFailing`。`mftiko_registry_up` 維持 0：API 沒有單一 registry 位址可探，這個 gauge 不表示某台 registry 是否可達（E10-D122）。

- 已經在跑的 worker 不受影響。已經有就緒版本的 agent 照用那一版 spawn（E12-D009）：worker 被殺照樣從快取重拉。
- **新的 session 建不了。** API 建立時要從該 repository 的 host 讀 manifest 並檢查 kind（E10-D120）。連不上，或帳密被拒，回 `registry is unavailable`（`registry_unavailable`）。catalog 沒接上的行程回 `registry is not configured`。這是設計：建立時以 registry 驗證策略，API 不設快取（E10-D012、E10-D057）。
- **列出 tag 也一樣。** `mftiko strategy list <repository>` 在連不上或 401、403 時回 `registry_unavailable`，detail 是 `registry unavailable`。不在 `allow` 是 `validation_failed`（E10-D119、E10-D121、E10-D127）。
- 一個就緒版本都沒有時（新主機、新的 conn 或 account 種類、新策略），需求維持 `PENDING`，reason 是 `artifact_pulling` 或 `artifact_unavailable`，不會變 `DEAD`。registry 恢復就自己接上。
- 401、403：同一份 `config.json` 裡沒有這個 host，或那一筆過期、沒有權限。對該 host 再做一次 `docker login <host>`，寫進 `MFTIKO_REGISTRY_CREDS`（或 API 的 `registry_creds`）指的同一個檔（0600，屬該服務的使用者），再重啟該 agent 或 API。API 列出的 detail 是 `registry unavailable`，建立的 detail 是 `registry is unavailable`（E10-D127）。STS 的 401、403 是永久錯誤，session 成為 `FAILED`，沒有 `artifact_pull`。
- **STS 暫時連不到某個 host。** 新 session 維持 `pending`。`SessionStatus` 有 `artifact_pull`（失敗次數與第一次失敗時間），`mftiko_artifact_pull_failing` 是 1。告警是 `MftikoArtifactPullFailing`（範例 `for: 5m`）。agent 的 log 是 `artifact pull will retry: artifact_unavailable`。
- **先看：** 那台 STS agent 主機到 repository host 的網路，以及該服務的 registry 帳密檔（`MFTIKO_REGISTRY_CREDS` 指到的 `config.json`，mode 0600）。暫時錯誤照原退避繼續拉。
- 恢復：condition 清掉，`mftiko_artifact_pull_failing` 回到 0。被拒絕的 artifact 仍是 `FAILED`，沒有這個 gauge。
- 確認：`PENDING` 的需求變 `READY`，`pending` 的 session 變 `running`。`MftikoArtifactPullFailing` 解除時，`mftiko_artifact_pull_failing` 是 0。

### 3.8 磁碟快滿

告警：`MftikoDiskLow`。

- 先看是誰：`du -sh /var/lib/mftiko/*/log /var/backups/mftiko /var/lib/postgresql 2>/dev/null`。
- **worker 的 log：** 輪替有上限（每個 stream 最多約 320 MiB，[輪替](operations.md#輪替)）。MD、TD 每小時清掉 7 天前不再出現的 worker 的 log。STS 的 log 在 spec 被刪時清（[保留期](operations.md#保留期)）。要立刻釋放就對 terminal 的 session `mftiko session delete <id>`。不要刪還在跑的 worker 正在寫的檔。
- **Postgres 的備份：** 先確認已經複製到別台，再刪最舊的，不要刪最新的。Postgres 自己的磁碟滿了，控制面就停了（[§3.6](#36-postgres-停機)）。
- **還原留下的資料庫 `mftiko_before_restore`**：確認還原沒問題後可以刪。
- 磁碟真的滿了，shim 會丟輸出並留一行 `bytes of stdout lost here`，worker 不阻塞。

### 3.9 API 不在

告警：`MftikoAPIDown`。

- session 與 worker 不受影響；console 與 CLI 不能用，新的 session 建不了。
- `systemctl status mftiko-api`、`journalctl -u mftiko-api`。常見：`MFTIKO_POSTGRES_DSN` 錯、`MFTIKO_ACCOUNT_KEYS` 少了或格式不對、設定檔解不開（部署 JSON 留著 `regions` 也會被拒絕）。
- 確認：`up{job="mftiko-api"}` 是 1，`/readyz` 200。

### 3.10 Postgres 的資料壞了

從備份還原，照[還原](operations.md#還原)的 7 步做，**第 3 步與第 5 步不能省**：前者沒做，agent 收養不了 worker；後者沒做，已經結束的 session 會重新啟動並繼續交易。備份之後的變更會沒有。

### 3.11 input 拉取失敗

沒有告警：被拒絕的 input 不重試，`mftiko_artifact_pull_failing` 不會是 1。暫時連不上 registry 的走 [§3.7](#37-registry-不可用)：session 停在 `pending`，帶 `artifact_pull`。

**先看：**

- `mftiko session show <id>`：phase `failed`，reason 是下表其中之一，incarnation 0，沒有 last exit。worker 沒有啟動過。spec 的 `inputs` 列出每個 input 的 repository 與 digest。
- 該 STS 主機：`journalctl -u mftiko-sts-agent --since -1h | grep 'input rejected'`，那一行有 `reason` 與原因（例如超過哪個上限、哪個 tar entry）。

| reason | 意思 | 做 |
|---|---|---|
| `artifact_too_large` | 壓縮後超過 STS 的 `-max-artifact-bytes`。API 的 `max_input_bytes` 比它大才會走到這裡 | 拆成幾個 input，或把兩邊一起調大（[上限](operations.md#上限)） |
| `artifact_unsafe_layer` | 解開時被拒：超過 STS 的 `-max-unpacked-bytes` 或 `-max-unpacked-files`（預設 4 GiB、100,000 個 entry），或有不允許的項目（絕對路徑、`..`、device、`.wh.*`） | 用 `mftiko-pack data` 重推，它在推之前就擋這些；超過上限就拆，或把 STS 與 `mftiko-pack data` 的同名旗標一起調大（[上限](operations.md#上限)） |
| `artifact_wrong_mediatype` | 那個 digest 不是資料 artifact，例如貼成策略 image 的 digest。API 建立時會擋，所以通常是 spec 不是經 API 寫的 | 用 `mftiko-pack data` 印出的 digest 重建 |
| `artifact_unauthorized` | STS 讀那個 host 得到 401、403。API 讀得到（建立成功），STS 的 `MFTIKO_REGISTRY_CREDS` 卻沒有那個 host，或那一筆過期 | 在 STS 主機對該 host `docker login`，寫進 `MFTIKO_REGISTRY_CREDS` 指的檔（0600，`mftiko-sts`），`systemctl restart mftiko-sts-agent` |
| `artifact_not_found` | 建立之後，那個 digest 在 registry 上不見了 | 重推，用新的 digest 重建 |

**做：** `failed` 不會自己重試。修好原因之後 `mftiko session delete <id> --yes`（已經 terminal），再 `mftiko session create -f`。

worker 有啟動、last exit 是 `init_failed` 的不是這一項：input 已經解開，是策略讀的路徑或內容不對。看 `mftiko session logs <id> --stream stderr`。

**確認：** 新的 session `running`；STS 的 log 有 `input ready`；策略的 log 沒有讀檔錯誤。

### 3.12 讀不到 session log

沒有告警。`mftiko session logs`、`export-logs` exit 22，`logs_unavailable (22)`；console 的 Logs 區塊顯示「目前讀不到 log」。API 讀不到該 session 所在 STS 的 log 端點（E14-D015、E14-D027）。worker 照常跑，只是讀不到。**SSH 讀檔照舊可用**：`mftiko session show <id>` 列出主機與路徑（[log 在哪裡](operations.md#log-在哪裡)）。

**先看：**

1. `mftiko session show <id>` 的 `sts_instance`，再 `mftiko instance show <sts>`：agent 在嗎？不在就是 [§3.2](#32-agent-不在)。
2. 該 STS 主機：`journalctl -u mftiko-sts-agent --since -1h | grep -E 'log endpoint|log listen'`。

   | 那一行 | 意思 |
   |---|---|
   | `log endpoint listening`，帶 `addr` 與 `advertise` | 端點開著。`advertise` 就是 API 連的位址 |
   | `log endpoint disabled: -log-token-sha256 is empty` | env 沒有 `MFTIKO_LOG_TOKEN_SHA256`，端點沒開 |
   | `log listen`（每 5 秒一次） | port 聽不起來，多半被占用（`ss -ltnp 'sport = :7442'`） |
   | 都沒有 | `MFTIKO_LOG_LISTEN` 是空的，端點關著 |

3. 從 API 主機直接問 agent，用 `advertise` 的位址：

   ```sh
   curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $(cat /etc/mftiko/api/log-token)" \
     "http://<advertise>/v1/sessions/<id>/logs/stdout?tail=0"
   ```

**做：**

| 結果 | 原因 | 做 |
|---|---|---|
| 200 | agent 正常。多半是 API 起來時讀到的 token 已經換過，或 API 連不到那台主機的時間很短 | `systemctl restart mftiko-api`，再試 |
| 401 | API 的 `log-token` 與 STS 的 `MFTIKO_LOG_TOKEN_SHA256` 對不上，通常是[輪換](operations.md#輪換-token)只做了一半 | 兩邊照 operations.md 對齊，重啟 |
| 404 | 該 agent 的 view 裡沒有這個 session | 確認 session id 與 `sts_instance`；spec 已刪的 session 本來就讀不到 |
| 503 | 同時讀取超過 `MFTIKO_LOG_MAX_STREAMS` | 等其他讀取結束（關掉多開的 `-f`、console 的 Follow），或調大 |
| 連不上、逾時 | 防火牆沒開給 API 主機、`advertise` 的名字在 API 主機上解析不到，或端點沒開（上一步） | 開 7442 給 API 主機，或設 `MFTIKO_LOG_ADVERTISE=<私有 IP>:7442` 再重啟 agent（[port 與防火牆](operations.md#port-與防火牆)） |

改 STS 的 env 要 `systemctl restart mftiko-sts-agent`；worker 不受影響。

**確認：** `mftiko session logs <id> --tail 1` exit 0；console 的 Logs 區塊有內容。

### 3.13 策略 log 的告警

告警：`MftikoStrategyLogError`（R1）、`MftikoStrategyLogCrash`（R2）、`MftikoStrategyOverloaded`（R5）。規則與設定見[策略 log 與告警](operations.md#策略-log-與告警)。一則告警是一個 session 的檔（`filename`），不帶 log 的內文（E16-D010）。

**先看：**

1. 哪個 session：告警有 `session_id` 就是它。只有 `filename` 時，照 annotation `logs` 的 Loki 查詢找 shim 那一行的 `worker sts/<session_id>`（[從 filename 查回 session](operations.md#從-filename-查回-session)）。
2. `mftiko session show <id>`：phase、reason、incarnation 與 last exit。
3. 那一段 log：`mftiko session logs <id> --stream stderr --tail 50`，就是 annotation `logs`；要整份用 `mftiko session export-logs <id>`。spec 已經刪掉、或 agent 不在（[§3.2](#32-agent-不在)）時，在 Loki 查 `{filename="<filename>"}`。

| 告警 | 那幾行 | 做 |
|---|---|---|
| `MftikoStrategyLogError` | 策略自己寫的 warn 以上；或 SDK 以 error 寫的 `init failed`、`start failed`（session 以 `init_failed` 結束）、`live not applied`（SDK 套不上新的 bindings，照舊的跑，例如 selector，E08-D046）、`on stop`（`OnStop` 回傳錯誤） | 依那一行。`init_failed` 多半是 params 或 input（[§3.11](#311-input-拉取失敗)的最後一段），修好之後重建 session |
| `MftikoStrategyLogCrash` | `panic: `、`fatal error: `：hook 外的 Go panic 或 runtime 錯誤，後面接 stack trace，worker 行程結束。hook 裡的 panic 由 SDK 接住，session 以 `crashed` 結束，不寫這一行。`[mftiko-shim] N bytes of stderr lost here`：shim 丟掉了輸出 | panic、fatal error：worker 照 restart 政策重啟或結束（[§3.1](#31-worker-被殺退避或放棄)）。以 `--tail 200` 或 `export-logs` 看 stack trace，修好策略、推新版再重建。`lost here`：磁碟滿（[§3.8](#38-磁碟快滿)），或策略寫得比 shim 寫檔快 |
| `MftikoStrategyOverloaded` | SDK 以 info 寫的 `hook exceeded 100ms`：有 hook 跑超過 100ms，之後的事件跟著延後。`td buffer full`：TD 的事件積壓到上限，session 以 `failed` 結束（E08-D015） | 從前後策略自己的 log 找出慢的 hook，hook 裡不做會阻塞的事。`td buffer full` 修好之後重建 session |

**確認：** 最後一行之後約 5 分鐘（規則的窗口）條件不再成立，Alertmanager 在下一個 `group_interval`（範例 5m）送 resolved。重建的 session 是新的 `filename`；舊檔的告警照樣自己解除。

`mftiko session logs` 把 worker 的 stderr 寫到 CLI 自己的 stderr（E14-D032）。接 `grep` 或寫進檔時要 `2>&1`，否則什麼都沒有。

**Loki 沒有某台主機的 log：**

1. `systemctl is-active alloy`；`journalctl -u alloy` 有沒有 `permission denied`。
2. `sudo -u alloy head -c 0 /var/lib/mftiko/sts-agent/log/sts/<h>.stderr`。讀不到時看 `ls -ld …/log/sts` 是不是 `drwxr-s--- … mftiko-ops`、檔的 group 是不是 `mftiko-ops`；v0.4.0 與更早的 agent 會清掉 setgid（E16-D036），照[Alloy 的權限](operations.md#alloy-的權限)補。
3. `curl -s 127.0.0.1:12345/metrics | grep -E 'loki_source_file_read_lines_total|loki_write_(sent|dropped)_entries_total'`：讀了沒有、送了沒有、丟了沒有。
4. 從那台 `curl http://<主機 A>:3100/ready`。連不上就看主機 A 的防火牆是否放行這台（[主機](operations.md#主機)）。

### 3.14 SYM 的 gRPC 讀不到

沒有告警。外部客戶端（grpcurl、Python grpcio）呼叫 `mftiko.sym.v1.SymService` 失敗，或 `WatchChanges` 只有 snapshot、收不到 `changed`。內部平面走 NATS，不受影響。設定與防火牆見 [operations.md「SYM 的 gRPC」](operations.md#sym-的-grpc)。

**先看：**

1. `journalctl -u mftiko-sym --since -1h | grep -E 'serving grpc|grpc token|grpc listen|sym change listener'`。

   | 那一行 | 意思 |
   |---|---|
   | `serving grpc`，帶 `addr` | gRPC 開著，`addr` 是實際聽的位址 |
   | 沒有 `serving grpc`，`serving sym` 的 `grpc` 是空的 | `MFTIKO_SYM_GRPC_ADDR` 沒設，gRPC 沒開 |
   | `exit` 帶 `grpc token file`、`-grpc-addr needs -grpc-token-file` | token 檔不在、讀不了或格式不對，SYM 起不來（systemd 每秒重啟） |
   | `exit` 帶 `grpc listen` | port 被占用（`ss -ltnp 'sport = :7450'`）或位址不是這台的 |
   | `sym change listener`（warn，一再出現） | LISTEN 連線一直斷，串流暫時收不到；看 Postgres（[§3.6](#36-postgres-停機)） |

2. 從客戶端主機查 health，不要 token：

   ```sh
   curl -fsS -H 'Content-Type: application/json' -d '{}' http://<SYM 私有 IP>:7450/grpc.health.v1.Health/Check
   ```

**做：**

| 結果 | 原因 | 做 |
|---|---|---|
| 連不上、逾時 | gRPC 沒開、防火牆沒開 7450 給這台、或聽在別的網卡 | 照 operations.md 設 env、開防火牆，`systemctl restart mftiko-sym` |
| health 是 `SERVING`，呼叫是 `Unauthenticated` | 沒帶 `authorization: Bearer …`，或 token 不在檔裡（輪換只做了一半） | 對齊 token 檔，重啟 SYM；grpcurl 連 `list` 也要帶 token（E22-D014） |
| `Unavailable`，訊息 `unavailable: …` | Postgres 讀不到 | [§3.6](#36-postgres-停機) |
| `WatchChanges` 以 `ResourceExhausted` 結束 | 客戶端讀得太慢，緩衝 256 則滿了（E22-D015） | 客戶端重開串流，拿新的 snapshot；讀串流的迴圈不要做慢的事 |
| `WatchChanges` 以 `Unavailable`（`change stream stopped`）結束 | SYM 重啟或關閉 | 客戶端重連 |
| `WatchChanges` 只有 snapshot，`Revisions` 卻前進了 | LISTEN 收不到通知：`DATABASE_URL` 經過 transaction pooling | 改成直連 Postgres（[LISTEN 要直連](operations.md#listen-要直連-postgres)），重啟 SYM |

**確認：** `psql "$DATABASE_URL" -c "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'mftiko-sym-hub'"` 是開了 gRPC 的 SYM 數；客戶端帶 token 打 `Revisions` 成功。
