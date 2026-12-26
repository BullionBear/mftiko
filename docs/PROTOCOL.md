> **狀態：草案 v1.115（2026-12-27）。** 依據 [DECISIONS.md](DECISIONS.md)。v1.115 依 E24-D015–E24-D032（#571）：§13 定案，新增 §14 TD worker 的實作契約並定案。MD：每個宣告的 worker 由 instance 的 scoped signing key 簽一份 NATS 憑證；artifact 依 digest 拉；`SourceDecl.api_id` 指到的帳號以 MD instance 的公鑰封裝，經 `mdctl.InitPayload.credentials` 送進 worker（§3.1 加 `/md/{inst}/pubkey`、`/md/{inst}/account/{api_id}`）；`mftiko-conformance -plane md`；選用的 Go library `sdk/md`。TD：帳號以 `worker` 宣告實作（`state.v1.Account.worker`、`tdctl.v1.InitPayload.params`，migration `0014`），平台不認得的 `kind` 要寫 `exchange`，換版是新的 incarnation，td-agent 要以 `-declared-workers` 開啟；`mftiko-conformance -plane td` 與 `examples/td/paper`。`Hello.contracts` 由內建的兩種 worker 報完整的三個。`api.v1` 升到 `3.4.0`。沒有宣告的 session 與帳號，行為與線上格式不變。v1.114 依 E24-D001–E24-D014（E24-01，#572）：新增 §13 MD worker 的實作契約（草案）：MD 的實作由 session spec 的 `sources` 宣告，MD agent 不解讀 venue 與 topic；自訂實作的行情 subject 是 `md.v1.f.{inst}.{source_id}.{topic}.{ticker}`，每個 worker 一份 NATS 憑證。沒有宣告 `sources` 的 session 與線上格式不變。v1.112 依 E09-D100（#567）：§8.5 `state_out` 重試推同一個暫存層，不重新打包；拒絕的推送以 1 分鐘起、上限 1 小時退避；沒有 data repository 時保留 volume、不打包。v1.111 依 E22-D016（E22-09，#556）：契約 S 定案，`sym/v1/service.proto` 移出 `breaking.ignore`。§7.3 補上實作已有的規則：請求上限 64 KiB（`ResourceExhausted`）、解不開的請求是 `InvalidArgument`、業務錯誤以外是 `Internal`、`Bearer` 不分大小寫、reflection 有 v1 與 v1alpha、health 的服務名、HTTP/1.1 只給 Connect 協議除錯。v1.110 依 E22-D015（E22-07，#554）：`WatchChanges` 實作；寫出跟不上、SYM 關閉與過濾錯誤的 status 與訊息。v1.109 依 E22-D014（E22-05，#552）：契約 S 的 `grpc.health.v1` 不驗 token，reflection 與 `SymService` 一樣要 token；關閉時 health 先轉 `NOT_SERVING`。v1.108 依 E22-D001–E22-D013（E22-01，#548）：新增契約 S（草案）：SYM 以 gRPC 對外，`mftiko.sym.v1.SymService`（`sym/v1/service.proto`）。請求與語意同 C6 的 `sym`，回覆各包一層 `…Response`，沒有 Refresh。每個 RPC 帶 bearer token，預設 h2c。錯誤對照 `InvalidArgument`、`NotFound`、`Unavailable`，status message 與 `sym` 的錯誤文字相同。`WatchChanges` 先送 snapshot 再送每次 commit，任一 replica 都收得到。C6 不變。v1.107 依 E08-D067（#545）：`DONE`、`FAILED` 的 `OnStop` 可以 `Cancel` 與 `BatchCancel`，`Submit` 與 `Recon` 仍拒絕。`td.order` 與 `td.evt` 留到 `OnStop` 返回，並在同一個期限內交付撤單結果。`stop` 加 `StopKeepTD`。v1.106 依 E06-D041–E06-D043（#542）：Bybit 私有連線不再訂 `dcp`（主網已沒有這個 topic，整批訂閱因此失敗）。account worker 在 Start 一直失敗時以沒有 state 的 `tdctl.Report` 回報最近一次的原因，TD agent 的 PENDING ack 寫成 `starting: <原因>`。`deps_timeout` 結束時，STS 也把沒有 READY 的 binding 寫成 `pending` 的 dependency Condition，API 還原成 `pending` 的 dependency。v1.105 依 E21-D083–E21-D087（E21-09，#521）：session 紀錄加 `sts_retired_at`，取自 `retired_instances`；退役的 STS 上的 session 不會 terminal，PMS 以它封口交易區間。`api.v1` 升到 `3.3.0`。v1.104 依 E21-D069–E21-D072（E21-08，#520）：`GET /session-records?api_id=` 只回 spec 引用了這個帳號的紀錄，含 W5 已刪的 session。migration `0012` 加 `api_ids BIGINT[]` 與 GIN，建立時寫入，既有列從 `spec_bytes` 回填。`api.v1` 升到 `3.2.0`。v1.103 依 E21-D066–E21-D068（E21-07，#519）：TD agent 以 CAS 寫 scope，API 新增 `GET /scopes`，`api.v1` 升到 `3.1.0`。v1.102 依 E21-D064–E21-D065（E21-06c，#535）：拿掉 API 設定的 `td_keys`。出現這個欄位（含 null 與空物件）載入失敗，錯誤寫明公鑰只在 etcd `/td/{inst}/pubkey`。沒有 fallback，也不再和設定比對後記 warn。Load 不再要求每個 TD instance 都有公鑰；沒有可用公鑰仍回 409 `td_pubkey_unavailable`。`api.v1` 仍是 3.0.0。dev compose 不跑 td1，`make dev-up` 把 seal key 的公鑰寫進 etcd。v1.101 依 E21-D056–E21-D062（E21-06b，#534）：reconcile 在副本沒有非 terminal session 引用、且距最後一個 `session_records.ended_at`（沒有則用副本 `created_at`）超過 `td_replica_grace` 之後，才先刪 etcd 副本再刪 `account_replicas` 列。預設是 TD 預設 linger 的 2 倍（10 秒），必須 ≥ agent 的 `-linger`；API 讀不到實際 `-linger`，短於 TD 預設 linger 只記 warn 並照常啟動。grace 期間的新 session 沿用現有副本。刪除帳號仍立刻刪所有副本。剛好滿 grace 不刪。`api.v1` 仍是 `3.0.0`。v1.100 依 E21-D047–E21-D055（E21-06a，#533）：`api.v1` 升到 `3.0.0`，路徑仍是 `/api/v1`。帳號請求與回應拿掉 `td_instance` 與 `region`；請求帶 `td_instance` 回 400。`AccountDeclInput.td_instance` 必填。migration `0011` 新增 `account_replicas`，主鍵 `(td_instance, api_id)`，把既有帳號的 `td_instance` 與 `sealed_credentials` 搬成一列副本。建立 session 時以該 instance 的公鑰封裝並投影，沒有可用公鑰回 409 `td_pubkey_unavailable`，不寫副本也不寫 spec。帳號更新改寫所有現存副本。`td_replica_grace` 與 linger 之後刪副本是 E21-06b，尚未實作。拿掉 `td_keys` 是 E21-06c，尚未實作。v1.99 依 E21-D042–E21-D046（E21-05，#517）：§7 的 TD subject 改為 `td.{order,view,evt}.{td_instance}.{api_id}`。這是 C6 的破壞性變更：不保留舊 subject、不雙訂閱。升級前須停掉所有 session（#522 E21-10）。`td_instance` 不得含 `.`、`*`、`>` 或空白，部署設定載入時檢查，不合法拒絕啟動。STS 交給策略的帳號資料帶 `td_instance`，SDK 用它與 `api_id` 拼 subject，不自行推測；目前值取自帳號紀錄，#518 E21-06 後改取自 session。其他語言的 SDK 同一條規則。Python SDK（lynxlinkage/mftik）另開票，本票不開工。`api.v1` 仍是 2.4.0。v1.98 依 E21-D035–E21-D041（E21-04，#516）：etcd 的 /td/{inst}/pubkey 是 TD 公鑰的準據，沒有時才退回 td_keys。migration 0010 的 td_pubkeys 記 SHA-256 指紋。指紋改變時 error log 與 mftiko_td_pubkey_changed_total，並重封該 instance 的副本。沒有公鑰回 409 td_pubkey_unavailable。值解析失敗視同沒有公鑰，不覆寫已記的指紋。api.v1 是 2.4.0。v1.97 依 E21-D027–E21-D031（E21-03b，#526）：帳號的建立、讀取、更新、刪除以 Postgres 為準（migration `0009_account_projection`）。`api.v1` 升到 `2.3.0`，加上 `exchange`、`exch_account_uid`、`deleted_at` 與 `include_deleted`；`td_instance` 仍在。過渡期仍把 sealbox 投影寫進該帳號的 `td_instance`。v1.96 依 E21-D015–E21-D017（E21-02，#514）：migration `0007` 的 up 刪掉 `0001_history` 的五張表（`orders`、`fills`、`backfill_scopes`、`backfill_cursors`、`algo_ownership`），down 以與 `0001` 相同的 schema 重建。§3.6 的 `AccountSettings` 刪除 `backfill_interval_s`（欄位 2）與 `backfill_requested_at_ns`（欄位 3），欄位號與名稱改為 `reserved`。§7 沒有 `td.backfill.{venue}`。v1.95 依 E21-D001–E21-D014（E21-01，#513）：交易歷史不在 mftiko，由 PMS 維護，§10 P18 定案、移出。§3.1 加 `/td/{inst}/pubkey`（TD agent 發布公鑰，API 以 TOFU 採信）與 `/td/{inst}/scope/{api_id}/{uid}`（TD agent 依 `Report.first_submit_ns` 寫入，只往 `LEAST` 改）；`/td/{inst}/account/{api_id}` 改為 API 從 Postgres 投影的副本，TD instance 在建立 session 時決定。§7 的 TD subject 帶 instance：`td.{order,view,evt}.{td_instance}.{api_id}`，每個 `(td_instance, api_id)` 一個 account worker；拿掉 `td.backfill.{venue}`、歷史補正服務與 `_INBOX_backfill`。§7.3 的歷史補正服務改為外部的 PMS，與 mftiko 共用 SYM。程式在 E21-02–E21-08 實作，之前仍照舊。v1.94 依 E04-D061–E04-D064（#510）：§2 topic 那節加 venue × topic 支援表，由 `go generate` 從各 venue 的 `Topics()` 產生，欄位是有或沒有、Absent、route（`Atom`）；kline 一列並寫 interval。測試比對文件與程式。v1.93 依 E09-D099（#504，lynxlinkage/mftik#478 E08-D005）：§8.2 非 Go 的 SDK 在策略 binary 嵌入 `mftiko.sdk=<lang> <version>` 一行，`mftiko-pack` 有這一行就以它填 `runtime` 與 `sdk`，沒有才讀 Go buildinfo；Go 的產出不變。v1.92 依 E20-D011（E20-02，#501）：§12 不限 Go SDK，Python SDK（lynxlinkage/mftik）也寫同一個格式，檔案逐 byte 符合 §12，以 `mftiko-eventlog dump` 讀（mftik E07-D002）；§12.2 的 `sdk_version`、`sdk_commit` 是寫這個檔的 SDK 自己的版本與 commit（mftik E07-D003）。格式不變，`format_version` 仍是 1。v1.91 依 E20-D001–E20-D010（E20-01，#495）：新增 §12，Go SDK 的策略事件紀錄。session spec 開啟時，SDK 把交給策略的輸入、hook 的開始與結束、下單與讀取的呼叫和回覆寫成 `VolumeDir()/eventlog/{incarnation}-{n}.mel`。檔頭帶 magic、`format_version`、SDK 版本與 commit、`session_id`、incarnation。每一框是固定 40 bytes 的框頭（長度、kind、flags、`rec_seq`、`recv_ns`、`t_ns`、`ref`）加原始 bytes，熱路徑不解碼、不重編碼、不轉 JSON，JSON 只由離線的 `dump` 產生。kind 只增不改，讀取端跳過不認得的。寫入器是 SDK 自己的 goroutine 與 ring，ring 滿就丟並計數，不阻塞 dispatcher；依大小輪替，保留上限由 spec 設定。§3.6 加 `SessionSpec.event_log`（欄位 17，`EventLog`），§6.1 加 `InitPayload.event_log`（欄位 12）與 `Report.event_log`（欄位 6，`EventLogStat`），都是相容擴充，預設關閉。§9.2、§9.3 寫明 phase 1 其他 SDK 可以忽略。`sdk.Replay` 是離線的回放比對，`Context` 加 `Now()`、`Rand()`。C6 不改，`OrderReply` 不加時間戳。`api.v1` 的 `info.version` 是 `2.2.0`。v1.90 依 E16-D037（E16-05，#485）：§4.5 S4 的輪替等寫完正在寫的那一行才換檔，檔案上限是 `max_bytes` 加 64 KiB。v1.89 依 E16-D020（#476）：§9.1 第 7 條拿掉 `event` 欄位約定，部署端的 log 告警只看等級、非 JSON 的行與 SDK 自己寫的訊息。v1.88 依 E16-D005、E16-D006、E16-D012（E16-01，#480）：§9.1 第 7 條的 log 建議加上 `message` 與 `level` 的字串，拒單、結果不明與 PnL 用 `event` 欄位。部署端的 log 告警依這些欄位比對；仍是建議，conformance 不檢查。`api.v1` 的 `info.version` 仍是 `2.1.0`。v1.87 依 E15-D017–E15-D022（E15-11，#474）：Go SDK 的 `ctx.Log()` 與 `sdk.Log()` 回傳 zerolog.Logger，與平台共用 `pkg/logger`。`component` 是 `strategy`，`version` 與 `commit` 來自策略自己的 release，`ctx.Log()` 另帶 `session_id`。log 寫 stderr。STS 在 agent 行程有設時把 `MFTIKO_LOG_LEVEL` 與 `MFTIKO_LOG_FORMAT` 傳給 worker，沒設就不傳。`api.v1` 的 `info.version` 仍是 `2.1.0`。v1.86 依 E15-D012–E15-D016（E15-08，#453）：STS 的 `-max-unpacked-bytes`、`-max-unpacked-files` 與環境變數 `MFTIKO_MAX_UNPACKED_BYTES`、`MFTIKO_MAX_UNPACKED_FILES`。省略或 0 是 4 GiB、100,000。負值讓 agent 不啟動。rootfs 與每個 input 各自比、不加總。`mftiko-pack data` 有同名旗標，預設不變，要與 STS 一起調。超過是 `INIT_FAILED`、reason `artifact_unsafe_layer`。API 不下載層，也不檢查解開後大小。MD、TD 仍用預設。`api.v1` 的 `info.version` 仍是 `2.1.0`。v1.85 依 E14-D036–E14-D040（E14-07，#442）：console 的 session 詳細頁看 log。`/events` 仍一頁一條；追蹤另開一條 EventSource（修改 E10-D107）。stdout、stderr 在前端依 `stream` 分頁。最後 N 行預設 200，可選 100、500、1000，每個分頁最多 5000 行。讀不到時顯示說明與重試，不自動重連；網路斷線由瀏覽器帶 `Last-Event-ID`。收到 `end` 顯示原因並關閉。下載是 `/logs/export` 的一般連結。`api.v1` 的 `info.version` 仍是 `2.1.0`。v1.84 依 E14-D031–E14-D035（E14-06，#441）：`session logs` 與 `session export-logs`。`--latest` 與 session id 互斥。`--stream` 在 CLI 過濾。SSE 在 `end` 之前斷線就重連，退避到 30 秒之後再失敗 exit 2。匯出先寫暫存再連結，不覆蓋，不核 sha256。`logs_unavailable` 的 exit 22 接到 CLI。`api.v1` 的 `info.version` 仍是 `2.1.0`。v1.83 依 E14-D011–E14-D015（E14-02，#437）：契約 L 寫上 HTTP 路徑、`Authorization: Bearer`、狀態碼與 `Frame` 欄位。`GET /v1/sessions/{session_id}/logs/{stream}` 的起點是 `tail`（行數，最後一行沒有換行也算）、`from=start` 或 `cursor`，恰好一個，另可 `follow`。API 對 agent 並行開 stdout、stderr；SSE 事件 `log`、`gap` 帶 `stream`，不保證跨 stream 順序。`id` 是 `stdout=<cursor>;stderr=<cursor>`。agent 的 401、503（帶 `Retry-After`）轉成 `logs_unavailable`，404 轉成 `not_found`。匯出由 agent 直接產出 tar.gz，API 原樣轉送、不暫存。`log_addr` 取自 spec 的 `sts_instance` 當選 leader 的 `AgentRecord`，空值或連不上是 `logs_unavailable`。`log.proto` 是草案，列入 `breaking.ignore`。`api.v1` 的 `info.version` 是 `2.1.0`。v1.82 依 E15-D001–E15-D011（E15-01，#446）：資料 artifact 由 `mftiko-pack data` 上傳（§8.4）。運維上傳的 config 沒有 `source`。解開時會被拒的項目讓打包失敗，`-L` 跟著 symlink 走。推送前檢查解開後 4 GiB、100,000 個 entry 與壓縮後 1 GiB，已有的 blob 不重傳。API 建立 session 時以 `allow` 比對 inputs 的 repository（修改 E10-D122），並以 `max_input_bytes`（預設 1 GiB）比對宣告大小。STS 的 data repository 必須在 `allow` 內。`mftiko-pack` 隨 CLI 的 tarball 發佈。格式與 STS 的處理不變。`api.v1` 的 `info.version` 仍是 `2.0.0`。v1.81 依 E14-D001–E14-D010（E14-01，#436）：契約 L（草案）是 API server ⇄ STS agent 的 HTTP，一期不開 TLS。一份共用 bearer，API 存 token、agent 存 SHA-256。`AgentRecord.log_addr` 在 STS 當選時寫入，值是 `-log-advertise`，預設 `<hostname>:7442`。agent 回 varint 長度前綴的 `mftiko.log.v1.Frame`。匯出是 tar.gz，`manifest.json` 在最後。CLI 加 `session logs`、`session export-logs`，`--tail` 預設全部，加 `--latest`。同時串流 16 與讀取 16 MiB/s 是 flag；一則 frame 256 KiB、follow 心跳 15 秒寫死。problem code `logs_unavailable`（HTTP 503，CLI exit 22）。範圍只有 STS session worker 的 stdout、stderr。一期不做 `-t`、`--since`、`--until`（#444）。`api.v1` 的 `info.version` 仍是 `2.0.0`（OpenAPI 在 #437）。v1.80 依 E10-D122–E10-D128（#430）：策略 image 的 host 取自完整 `repository`。API 不再設定單一 registry 位址，STS 不再有 `--registry`。帳密仍是一份 Docker `config.json`，多個 host 是多筆 `auths`，沒列出的 host 匿名。`plain_http` 改成 host 清單。資料 artifact 的 repository 是完整路徑。`mftiko-agent-latest` 與 MD、TD 仍用單一 `--registry` 與布林 `--plain-http`。401、403 仍是既有的 `registry_unavailable`。`mftiko_registry_up` 維持 0。`api.v1` 的 `info.version` 仍是 `2.0.0`。v1.79 依 E10-D118–E10-D121（#429）：策略選擇改為 `repository` 與 `ref`，拿掉 `id`，沒有相容期。`api.v1` 在原地升到 `2.0.0`，路徑仍是 `/api/v1`。`allow` 取代 repository 清單，單獨的 `*` 只開這一個 registry。建立 session 讀 manifest 並檢查 `kind`。列出改為 `GET /strategies?repository=`。每台 registry 的帳密不在這張（#430）。GC 仍依 digest。CLI、console 與 runbook 一起改。v1.78 依 E12-D079（#413）：SYM 有自己的 NATS user，由 `mftiko-nats-dev` 簽發（`creds/sym-{inst}.creds`）：publish `sym.v1.changed.>`，subscribe `sym`，回答 `sym` 時一則、兩分鐘。沒有 inbox。之前沒有工具發這個 user，accept 借用可收發所有 subject 的觀察端 user。MD、TD、STS、controller 的行為不變。v1.77 依 E12-D075–E12-D078（E12-12，#406）：§3.3 `SessionStatus.restart_count` 是這個 agent 進程重啟這個 session 的累計次數，輪換後從 0 起，之前一直沒有寫。Binance 的帳號種類只接受 ed25519。MD、TD、controller 的行為不變。v1.76 依 E12-D067–E12-D071（#403）：STS agent 暫時拉不到 artifact 時 session 維持 PENDING、照原退避重試、不放棄。SessionStatus 加 `artifact_pull` condition（失敗次數與第一次失敗時間），成功即清除；永久錯誤仍 FAILED、不寫這個 condition。API `/metrics` 加 `mftiko_artifact_pull_failing{instance,region,digest}`（0／1）與 `mftiko_artifact_pull_fail_since_seconds`。門檻由部署端決定，範例 `for: 5m`。範圍只有 STS。MD、TD、controller 的行為不變。v1.75 依 E12-D062–E12-D066（#401）：md conn worker 以 NATS 斷線與重連 handler 經 shim 的 socketpair 上報 `mdctl.Report.bus_up`（optional bool，欄位 8），不經 NATS。md-agent 寫成 `WorkerStatus.conditions`（欄位 10）的 type `bus_disconnected`：status true 是斷線，false 是連著。`EntryStatus` 與 `READY` 不變，phase 不變。API 輸出 `mftiko_worker_bus_up{instance,plane,region,worker}`，0 或 1，mftiko 不計時，範例 `for: 15s`。重連 handler 一觸發就回到 1，不改 `ReconnectBufSize`，訂單簿要幾秒才追上。只做 md conn worker。TD、STS、controller 的行為不變。v1.74 依 E12-D054–E12-D058（E12-07，#380）：§3.2 W4 從快照還原 etcd 一律 `--bump-revision <bump> --mark-compacted`，bump = 還原前的 revision − 快照的 revision + 10 億，revision 不倒退，讀取端從 compacted 重新 list。W2 還原之後、agent 與 controller 起來之前，該 region 的 epoch 加上同一個 bump。快照由主機 A 每小時存，每個 region 留 72 份。MD、TD、controller 的行為不變。v1.73 依 E12-D049–E12-D053（E12-06，#379）：§3.2 W1 的角色表由 `mftiko-etcd-roles -apply` 套上，只補缺少的 role、user 與 permission，不刪多出來的。新 user 的密碼在 `-secrets` 同名檔案，沒有就先產生。已有的 user 不改密碼。`api` 與 `root` 各 region 同一個密碼。controller 仍先讀 `MFTIKO_ETCD_PASSWORD_<region>`（E12-D045），`-apply` 預設寫成同一個，也可以各 region 不同。token 是 jwt、ES256、`ttl=5m`。換簽章金鑰後舊 token 被拒，client 重新認證，服務不用重啟。etcd 與 NATS 一期不開 TLS。MD、TD、controller 的行為不變。v1.72 依 E12-D044–E12-D048（E12-08，#381）：§0 一期只在 home region 的主機跑一個 controller，不做熱備援，靠 systemd `Restart=always` 拉回。每個 region 的 etcd 使用者都是 `controller`，密碼先讀 `MFTIKO_ETCD_PASSWORD_<region>`，沒有再用 `MFTIKO_ETCD_PASSWORD`。region 可寫 `dial_timeout`、`request_timeout`、`stale_after`，沒寫或 0 用現在的預設（dial 5 秒、不加額外的 unary 逾時、過舊 15 秒）。W9 斷線行為不變，告警用 `mftiko_region_available`。搬 home region 時兩個 home 不同的 controller 不要重疊（E13-D038）。MD、TD 的行為不變。testnet 的重啟、換版、斷線恢復留給 #385。v1.71 依 E12-D038–E12-D043（E12-10，#383）：§0 的 API 加上 `GET`／`HEAD /metrics`，不認證、不記稽核、不在 OpenAPI，比靜態檔先對上。Prometheus 文字只含 mftiko 自己的 gauge：`mftiko_agent_up`、`mftiko_controller_leader`、`mftiko_worker_phase`、`mftiko_region_available`、`mftiko_postgres_up`、`mftiko_registry_up`。agent、controller、worker 系列等該 region 第一次同步之後才出現；之後 `AgentRecord` 的 key 在就是 1，region 後來過期也維持。`mftiko_region_available` 與 `/readyz` 用同一個 15 秒比較（E10-D014）。磁碟、CPU、記憶體不輸出。不打 webhook、不設門檻，範例規則在 `docs/operations.md`。§4.5、§4.6：`{h}.shim.log` 在 10 MiB 輪替，保留 3 份（含正在寫的）；agent 仍把檔案接到 shim 的 stdout／stderr，不接 pipe，shim 讀完 `Launch` 後重新開啟並把 fd 1 與 fd 2 指過去。MD、TD 在啟動時與每小時刪除不再出現的 worker key 的 log，mtime 嚴格早於可設定天數（預設 7）。STS 的清理與各平面的控制行為不變。v1.70 依 E12-D033–E12-D037（E12-09，#382）：§3.7 定案 instance 永久退役，P11 從 §10 移出。`mftiko instance retire` 在 `AgentRecord` 不在時寫 Postgres `retired_instances` 與 `/retired/{inst}`，還在則 409。controller 對退役的 STS 寫 `SessionDemand.end_reason = instance_retired`，再依 N4 刪需求與指派並釋放 `algo_id`；退役的 MD、TD 不再接受新指派。`mftiko-retire-clean` 以該 instance 的 etcd 使用者刪 W1 屬於它的 key。同名 agent 看到 marker 就拒絕註冊。既有行為只在 `/retired/{inst}` 存在時改變。v1.69 依 E12-D027–E12-D032（E12-13，#391）：§0 的換版 migration 由自己寫的 `mftiko-migrate` 套用，不引入 golang-migrate 或 goose。`up` 讀嵌入的 `*.up.sql`，跳過 `schema_migrations` 已紀錄且 sha256 相符的；每個檔案與紀錄同一個交易，先拿 `pg_advisory_lock`。sha256 或 name 與紀錄不同、或紀錄沒有對應檔案，就停、不套新檔。子指令只有 `up` 與 `status`，沒有 `down`。驗收從空資料庫跑 `mftiko-migrate up`。v1.68 依 E12-D016–E12-D021（E12-05，#378）：§0 與 §4.6 的 agent unit 用 `KillMode=process`、`OOMPolicy=continue`，shim 留在 agent 的 cgroup，`stop` 與 `restart` 只結束 agent，新 agent 收養；沒有 `PrivateTmp=`、`ProtectSystem=`、`RuntimeDirectory=`；`TimeoutStopSec=30s`，沒有 `ExecStop=`。全部 unit 是 `Restart=always`、`RestartSec=1s`、`StartLimitIntervalSec=0`。etcd 與 NATS 的 unit 跑官方 binary，Postgres 沿用發行版的 unit。驗收是 `systemd-analyze verify`，以及 Ubuntu 上用 systemd 對三種 agent 做 restart、stop 再 start、對 MainPID 的 SIGKILL。controller 停機不影響 session 的演練在 #385。v1.67 依 E12-D022–E12-D026（E12-04，#377）：§0 寫 host binary 的安裝與換版。`bin/mftiko-release` 做 fetch、install、switch、rollback、gc、list；switch 先 `mftiko-migrate up`，再安裝 unit、原子換 `current`、只重啟本機啟用的服務，然後 gc；rollback 不降 schema；gc 留最近 3 版與 `current`，行程還指著的不刪。與 #378 平行，後合併者 merge main 並取下一個 PROTOCOL 版本。v1.66 依 E12-D011–E12-D015（E12-03，#376）：§8.3 的 GC 保留目錄裡的最新版。STS 只對磁碟上有紀錄的 repository 在背景解析 `latest`，失敗就留著該 repository 的 rootfs；MD、TD 的 keep 是正在跑的、正在拉或解開的，加上最後一個通過驗證的 digest。v1.65 依 E12-D008–E12-D010（E12-02，#375）：§8.1、§8.3 拿掉 MD、TD 的例外。md-agent、td-agent 在背景追蹤 `latest`，spawn 用最後一個通過驗證的版本；沒有就緒的版本時需求項目維持 `PENDING`，reason 是 artifact 的 reason。v1.64 依 E12-D001–E12-D007（E12-01，#374）：§0 寫一期的部署：兩台主機、兩個 region，host binary 的 tarball，`/opt/mftiko` 的目錄配置，`/etc/mftiko` 的設定與祕密，每個服務一個 Unix 使用者，一個 controller。v1.63 依 E01-D012–E01-D016（E1-24，#277）：§3.2 W2 的 term 在 server 端選主 lease 過期之前結束。同一個 lease 另外呼叫一次 KeepAlive，只取回應時間，不換掉 `concurrency.Session`，選主不變。期限 = 最後一次 keepalive 回應時間 + TTL − TTL/3（2/3 TTL）。TTL 用 server 回應裡的值，時間用單調時鐘。第一次回應前以 Grant 回應時間起算。期限到即以 `ErrSessionLost` 結束（訊息註明 keepalive 期限），與 `Session.Done()` 同一條路，不另外 Revoke。2/3 TTL 必須大於一次 token 重連所需的時間；TTL 設太短，term 會在 server 端 lease 仍有效時提前結束，這是設定的下限，不另外處理。不採「重連中放寬」。v1.62 依 E10-D117（#371）：§3.2 W5 寫明最後的 status 存成 proto bytes（`final_status`），W5 與立即刪除都寫，`GET /session-records` 以 `final` 回傳。v1.61 依 E11-D035–E11-D037（E11-08，#360）：§0 寫 CLI 的發佈與 `mftiko version`。`v*` tag 的 GitHub Release 附 darwin/arm64、darwin/amd64、linux/amd64、linux/arm64 的 tarball 與 `SHA256SUMS`；`mftiko version` 印 CLI 版本與對應的 `api.v1` `info.version`。v1.60 依 E11-D029–E11-D034（E11-07，#359）：§0 寫 `mftiko session watch` 與 `session create --wait`、`session end --wait`。SSE client 自寫，用標準庫逐行解析 `event`、`id`、`data`，不加套件。`GET /events` 只訂 `sessions`（帶 id 加 `session_id`），只用 Bearer，不送 cookie，不補 `Content-Type`；這條連線不套 `--timeout`。重連指數退避 1–30 秒，帶最後的 `Last-Event-ID`；45 秒沒有任何內容（含等待標頭）視為斷線；`reset` 留在同一條連線、重新 list 再續接，不清除 `Last-Event-ID`。`watch` 無限重試，context 取消則 exit 0；`--wait` 重試到 `--wait-timeout`（預設 10 分鐘），逾時 exit 38，名稱「等待逾時」。不帶 id 時 TTY 重畫表格，`-o json` 或非 TTY 每個事件一行 JSON；帶 id 重畫 `session show`，`session_removed` 印一行說明並 exit 0。`create --wait <phase|terminal>` 印出建立結果後等到該 phase 或 terminal；`end --wait` 確認並 POST 之後等到 terminal。exit code 先符合先用：指名 phase 相符回 0；`end_reason=ended_by_spec` 回 0（沒有 `assignment.end_reason` 時，`status.reason` 若是已知結束原因就用它）；`outcome=done` 回 0；30 `failed`、31 `init_failed`、32 `crashed`、33 `hung`、34 `unknown`；35 `deps_failed`、36 `deps_timeout`、37 `invalid_spec`；phase `done` 且沒有 outcome 與結束原因回 0，其餘 terminal 回 30。文件與輸出是 `mftiko: <名稱> (<號碼>)`。等待中 `session_removed` 再 GET：404 回 39「等待中 session 被刪除」；503 `region_unavailable` 則 stderr 警告並重試到逾時（exit 38），不回 exit 17。v1.59 依 E11-D024–E11-D028（E11-06，#358）：§0 寫 `mftiko session` 的 list、show、end、delete，以及 `mftiko record` 的 list、show。`session list` 篩選是 `--phase`（可重複）、`--active`、`--sts-instance`，分頁沿用 E11-D010–E11-D012（`SessionList` 帶 freshness，自動翻頁的 `-o json` 合併成 `{"items","freshness"}`，與 `account list` 相同）。`session show` 印 spec 摘要（策略 `id`（回應有才印）、名稱、digest 前 7 碼（不含 `sha256:` 前綴）、STS instance、本地 `created_at`、`created_by`）、狀態（`phase`、`reason`、重啟次數）、需求項目（ack 狀態，`REJECTED`／`DEAD` 標出並附原因）、dependency Condition、結束資訊（`outcome`、exit code、signal），最後印 log。log 位置是 `<sts_instance> <host>:<完整路徑>`；`AgentRecord.last_known` 為真時註明「最後已知，agent 目前不在線」。一期不讀 log 內容（E10-D015）。`session end` 用 E11-D009 確認，已結束仍成功。`session delete` 用同一確認；非 terminal 回 `not_terminal` 時 exit 14，並提示先執行 `session end`。`record list` 的時間接受 RFC 3339 或 `YYYY-MM-DD`（本地時區午夜），不收相對時間，分頁照 E11-D010。E11-D013 修訂：短 digest 統一為前 7 碼（不含 `sha256:` 前綴），`strategy list` 由 12 碼改為 7 碼。main 的 v1.58（E11-D019–D023）接在本句之後，兩邊的決策編號與版本都留下，v1.59 為最新。v1.58 依 E11-D019–E11-D023（E11-05，#357）：§0 寫 `mftiko session create`。session 檔與 `SessionCreate` 一對一，YAML、JSON 與 `-f -` 都用 `gopkg.in/yaml.v3` 在節點層級轉成 JSON，數字保留原文、不經 float，重複 key 報錯。不明確的數字（前導零、`0x`、`0o`、`.inf`、`.nan`）報錯並指出行號，要求加引號，不猜進位。布林照 YAML 1.2，`no`、`on`、`yes`、`off` 是字串且不警告。每次執行產生 UUID 作 `Idempotency-Key`，`-idempotency-key` 可指定；只在連線失敗或逾時重試，最多 3 次，間隔 1、2、4 秒，沿用同一個 key。同 key 不同 body 的 409 說明「此 key 已用於不同內容」並印出 key；錯誤輸出一律附上 key。JSON Pointer 對回 `檔名:行:欄 路徑 訊息`，對不到只印路徑。成功印 `session_id` 與解析到的 digest。client 不重複 API 的驗證。§1 這些仍是契約 A 的客戶端慣例，不改 OpenAPI。v1.57 依 E11-D014–E11-D018（E11-04，#356）：§0 寫 `mftiko account` 的 list、show、create、update、delete。憑證只從 `-key-file`、`-secret-file`、`-passphrase-file` 讀（`-` 是 stdin，最多一個；TTY 上沒給的必要檔案改為不回顯輸入，ed25519 的 secret 讀到 EOF），ed25519 的 secret 原樣送出，HMAC 的值只去掉結尾一個換行。`key_types` 一種就用那一種，多種要 `-key-type`。送出前讀 `/account-kinds`，`supported` 為 false 則 client 不送出，exit 10，訊息與 API 的 400 相同。必要欄位依 `key_types` 與 `passphrase`。`account create` 的 `-td-instance` 必填，名稱先對文法再讀 `/instances/{name}`，不是 td、不在 topology 或名稱不合法就不送出。`account update` 先讀 `revision` 再 CAS，給了任一憑證檔就換整組，一組都沒給就不送 `credentials`。409 `conflict` 不重試，exit 13，並提示重新執行。`account delete` 帶讀到的 `revision`，確認用 E11-D009，409 `referenced` 列出 `referenced_by`，exit 15。輸出與 `-v` 都不含憑證。`account list` 沿用 E11-D010–E11-D012（與 #355 的 v1.56 並行）：預設以 `limit=1000` 翻完，`-limit` 限制總筆數，`-cursor` 只取該頁且 `-o json` 原樣輸出；自動翻頁的 `-o json` 合併成單一 `{"items","freshness"}`，`unavailable_regions` 取各頁聯集，不帶 `next_cursor`；有 `unavailable_regions` 或 `controller_absent` 時 stderr 只警告一次，exit code 不變。v1.56 依 E11-D010–E11-D013（E11-03，#355）：§0 的 mftiko 加上策略、instance 與帳號種類的唯讀查詢。strategy list 與 strategy versions 預設自動翻頁，每頁 limit=1000；--limit N 限制總筆數；--cursor 只取一頁。自動翻頁的 -o json 合併成 {"items":[...]}，unavailable_regions 取各頁聯集，不帶 next_cursor；--cursor 照 E11-D008 原樣輸出。有 unavailable_regions 或 controller_absent 時 stderr 警告一次並列出缺少的 region，exit code 不變。單一資源 503 是 region_unavailable（exit 17）。registry_unavailable（exit 19）的訊息明寫為 registry 連線問題。strategy list 顯示 latest 的 tag 與 digest 前 12 碼；strategy versions 在 digest 等於 latest 的列標 latest；strategy show 印完整 digest。§1 這些仍是契約 A 的客戶端慣例，不改 OpenAPI。v1.55 依 E11-D001–E11-D009（E11-02，#354）：§0 寫 `cmd/mftiko` 只對 API 說話（`mftiko-pack`、`mftiko-seal` 維持獨立）、標準庫 `flag` 的分派與 `help`、設定檔與 context、TLS、`login`／`whoami`、exit code（`invalid_artifact` 為 21）、表格與 `-o json`、確認函式；§1 寫這些是契約 A 的客戶端慣例，不改 OpenAPI。v1.54：決策編號改成 `Eee-Dsss`（DECISIONS 的編號說明），只換號碼，內容不變。v1.53 依 E10-D116（E10-20，#325）：§1 契約 A（`contract/openapi/api/v1.yaml`）定案，`info.version` 為 `1.0.0`，CI 的 `oasdiff breaking` 遇到不相容的改動就失敗；§10 移出已定的 P8（§3.2 W10、E10-D006）。v1.52 依 E10-D110（E10-19，#324）：§0 的認證，`Content-Type: application/json` 只對 cookie 認證的寫入（沒有 body 的也算）與登入要求，Bearer 不檢查。v1.51 依 E10-D104–E10-D109（E10-18，#323）：§0 寫 session 詳細頁的 phase、incarnation、`end_reason`、需求項目的狀態與 `REJECTED` 原因、log 的主機與完整路徑（附複製；`AgentRecord` 不在而用最後已知值時加註）、`state_out` 只顯示 digest 並可複製且不下載、結束按鈕先確認且 `ended` 或 terminal 時不顯示並呼叫 `POST /sessions/{id}/end`；agents 頁依平面分組、最後已知的 `AgentRecord` 加標記、`controller_absent` 與 `unavailable_regions` 用頁頂橫幅；market 頁唯讀列出 MD instance 與各 feed 狀態，不加搜尋或篩選；每頁一條 EventSource，只訂該頁需要的 topic，收到 `reset` 重新 list。v1.50 依 E10-D092–E10-D097（E10-13，#318）：`AgentRecord` 加 `host`、`work_dir`，當選時寫入；STS 寫 terminal `SessionStatus` 時，依當下 `SessionDemand.bindings` 的 `REJECTED`、`DEAD` 各寫一個 `dependency` Condition，需求已不在則不寫；每條 SSE 連線對每個 region 從 `Last-Event-ID` 的 revision+1 開 etcd watch，compacted 送 `reset`，不經 mirror；送出緩衝滿了就斷線；副本在記憶體保留最後的 `AgentRecord` 並標明最後已知值，重啟後沒有就只標示不在；`/session-records` 依 `created_at` 由新到舊。§3.2 W4、W7，§3.3 N3。v1.49 依 E10-D098–E10-D103（E10-16，#321）：§0 寫帳號頁的種類選單（`supported` 為 false 的灰色不可選並附原因）、TD instance 自由輸入且不讀 `/instances`、更新時憑證區預設收起（勾「更換憑證」才展開，不勾沿用原密文）、ed25519 的 secret 用保留換行的多行文字框並可選讀入 `.pem`（關閉自動填入與拼字檢查，送出後立即清除、不存、不回顯，bytes 為原樣 PEM）、HMAC 的 key、secret、passphrase 維持 password、刪除先確認（409 `referenced` 列出 `referenced_by` 的 session，409 `conflict` 重新載入後再確認）、列表顯示種類、TD instance、`referenced_by`（session 可點）。與 #318 的 v1.48 平行，後合併者 merge main 並維持版本單調。v1.47 依 E10-D086–E10-D091（E10-17，#322）：§0 寫策略頁的版本與 manifest，以及建立 session 的精靈（策略與版本、params 原樣送出、feeds 自由輸入、帳號下拉與本 session 宣告的 algo_id（1–1023，換帳號清空）、name 與 sts_instance、重啟與逾時與限制、每次打開產生的 Idempotency-Key、JSON Pointer 對到欄位、session 列表與建立成功後的詳細頁）。與 #317 的 v1.46 平行，後合併者 merge main 並維持版本單調。v1.46 依 E10-D080–E10-D085（E10-12，#317）：terminal session 過保留期由既有 reconcile 刪 spec 與 status，先關閉 `session_records` 再 `deleteIf`；Postgres 不可用則該輪不刪，`DELETE /sessions/{id}` 回 503 `storage_unavailable`；etcd 有 session 而沒有列則不刪、只告警；只有 status 時以該 key 的 `mod_revision` 刪；立即刪除非 terminal 回 409 `not_terminal`，成功與重複刪除回 204，稽核沿用中介層的 DELETE。§0、§3.2 W5、W10。v1.45 依 E10-D068–E10-D073（E10-11，#316）：建立 session 可選帶 Idempotency-Key，同 key 同 body 回同一個 session，同 key 不同 body 回 409，保留 24 小時；pending 逾 2 分鐘且 etcd 沒有對應 spec 標 abandoned，之後 create_revision 與雜湊對上則改回同一列 created；每個副本每 30 秒以及 mirror 變動時 reconcile，有條件 upsert、不選主；雜湊不同只記 error log 與計數器，只同步 desired_state 與 terminal 結局；etcd 有 spec 而 Postgres 沒有列時只告警不補列（E10-D072 修改 E10-D031）。§0、§3.2 W10。v1.44 依 E10-D062–E10-D067（E10-09，#314）：§3.2 W10 寫建立帳號必帶憑證、更新省略則保留原密文、憑證格式檢查、`td_instance` 與公鑰、`name` 依副本不重複，讀取不回傳明文、密文或指紋；§3.6 改由 API 以 `internal/platform/sealbox` 封裝，`cmd/mftiko-seal` 仍用於重封。v1.43 依 E10-D074–E10-D079（E10-15，#320）：§0 寫 console 用 openapi-fetch client；樣式是 Svelte scoped CSS 與全域 CSS 變數；即時更新用瀏覽器原生 EventSource（cookie、Last-Event-ID、reset 重新 list）；401 導向 /login 後回原頁，token 不進 localStorage；狀態是 Svelte 5 runes 的全域 store；vite dev 把 /api proxy 到 localhost:8080；CI 跑 svelte-check 與 build。#314（v1.41）與 #316（v1.42）平行，後合併者 merge main 並維持版本單調。v1.40 依 E10-D048–E10-D055（E10-07，#312）：§0 寫 API 啟動時建立 Postgres 連線池但不等連上（修改 E10-D024），readiness 仍只看 etcd；稽核列進有上限的佇列由背景寫入，SIGTERM 在 E10-D027 的收尾時限內寫完；cookie 一律 Secure；Bearer 優先；稽核 body 為 jsonb、上限 64 KiB；X-Request-Id 由伺服器產生；來源只記 RemoteAddr；登入不限速，token 至少 32 bytes 隨機值只以 SHA-256 入設定。v1.39 依 E10-D056–E10-D061（E10-10，#315）：策略目錄沿用 `internal/platform/artifact` 的 oras-go client 與 manifest 解析，只加唯讀的 list tags 與 tag 解析，既有函式不變；目錄不快取，列出版本時同時最多 8 個解析；一次取回完整 tag 清單、依 tag 名稱排序，`latest` 是普通項，API 以既有 cursor 分頁；連不上或 registry 5xx 回 503 `registry_unavailable`，manifest 不是策略 artifact 回 502 `invalid_artifact`，找不到回 404；registry 位址、Docker config.json 與 `plain_http` 放在 API 的設定，載入不連線；測試用 CI 的 `registry:2`。§0、§8.1、§8.3。v1.37 依 E10-D043–E10-D047（E10-04，#309）：§1 寫明契約 A 在 E10-20 之前 CI 照跑 `oasdiff breaking`、印出報告但不擋，base 沒有規格就略過。並依 E10-D032 把 `session.proto` 的 `FeedDecl.md_instance` 註解改成「API 驗證後填入」。v1.36 依 E10-D042（E10-08，#313）：§3.2 W10 寫明 API 的寫入走 `state.APIWriter`（put 只限 `spec/`、`account/`，`status/` 只能刪）；條件不成立回 409，etcd 不可用回 503 且寫入可能已生效；配號只查可用 region 的副本，要寫入的 region 不可用就回 503；任何 key 帶著 `session_id` 都算佔用；reconcile 只刪沒有 spec 的 status，以 spec 的 `create_revision` 對應 `session_records`。v1.35 依 E10-D040、E10-D041（E10-06，#311）：§3.1 寫明 `status/` 的寫入權是刻意的缺口（etcd RBAC 不分寫入與刪除，W5 要刪 status，所以 `api` 拿整個前綴的寫入權；W1「status 只有 STS 寫」在 status 上只靠 API 程式守），key 表與 `api` 角色對齊，測試在 `TestRBACEnforced`。v1.34 依 E10-D031–E10-D039（E10-03，#308）：契約 A 的規格在 `contract/openapi/api/v1.yaml`；§3.2 W10 的建立與刪除先寫 Postgres 的 `session_records`。v1.33 依 E10-D030（E10-14，#319）：§9 的 `-violate subject` 改把單送到 `td.view.{api_id}`。session 有權限送、但不是下單 subject，單不會出現在 `td.order`，檢查仍判不合格，不再依賴權限擋下。v1.32 依 E10-D023–E10-D029（E10-05，#310）：§0 寫 API 進程的三類設定、驗證但不連 Postgres 與 registry、每個 cluster 一個 Mirror 監看整個 `/mftiko/v1/`、任一 region 可用時 `/readyz` 回 200 並列出 `unavailable_regions`、全部不可用才 503、`/healthz` 只看進程、SIGTERM 後 readiness 先轉 503 再等進行中請求最多 10 秒（可設定）並以 0 結束、`-web` 從磁碟提供靜態檔且非 `/api/` 又找不到檔案回 `index.html`、有憑證則 HTTPS 與 HTTP/2 否則明文 HTTP 只給 dev、監聽預設 `:8080`；§3.2 W4 寫明這個前綴不拆。v1.31 依 E10-D019–E10-D022（E10-02，#307）：第二段清理只看 reconcile 手上的 spec 檢視，等第一次完整 list 才開始；刪除順序是 shim log、incarnation key、`terminal.json`、`sessions/<id>/`；log 檔與目錄建立後 Chmod 0640/0750，不受 umask 影響，目錄上已有的 setgid 保留；shim 每次啟動把 `${WORK_DIR}/log/{plane}` chmod 成 0750，已存在的舊 log 檔不改。v1.30 依 E09-D095、E09-D096（#327）：§3.3 的 `SessionStatus.phase` 加上「結束在重啟策略判斷之前寫 `STOPPING`」；§8.4 的 inputs 在 rename 之前就唯讀。v1.29 依 E10-D002–E10-D018（E10-01，#306）：§0、§1 加上 API 的契約 A（OpenAPI，JSON，是 protobuf 的例外）；§2 的 `session_id` 只保證存活與保留期內唯一，`api_id` 隨機配號，`algo_id` 的檢查改為與 E06-D016、E10-D012 一致；§3.2 的 W5 加上保留期，新增 W10（API server 的寫入），§10 的 P8 定案；§4.5 S4 的 log 檔改成 0640、目錄 0750，STS 的 log 在 spec 被刪之後才清；§7 刪掉 `log.{plane}.{id}` 與 session 的 `log.sts.{session_id}`；§8.4 的清理拆成兩段，registry 的資料 artifact 一期不刪。v1.28 依 E09-D094（#302）：C3 的 `shim.proto` 與 C4 的 `worker.proto`、`common.proto` 定案。v1.27 依 E09-D027、E09-D093（E9-12，#290）：`state.proto`、`session.proto`、`stsctl.proto` 與 §8 的 artifact manifest 定案，§8.2 加上 manifest 的相容規則。v1.26 依 E09-D091、E09-D092（E9-12，#290）：selector 的型別搬到各自 package 的 `selector.proto`，留在草案清單到 E5；`session.proto` 刪掉定案前的 `reserved`。`state.proto` 的 `AccountSettings` 註解與 §3.6 對齊。v1.25 依 E09-D085–E09-D090（E9-10，#288）：§8 在 `v*` tag 與 `workflow_dispatch` 打包 conn、account worker，推 `ghcr.io/bullionbear/` 的 `mftiko-md-conn`、`mftiko-td-account`，tag 是 git tag 與 `latest`；workflow 只推、不設可見度，第一個 tag 前由 org owner 把 Package creation 設成 Public；`-kind` 預設 strategy，`md.conn`／`td.account` 單層 `bin/worker`、contracts 固定、`sdk` 留空；一期只 `linux/amd64`，PR 對 `registry:2` 推了再依 digest 拉回。v1.24 依 E09-D078–E09-D084（E9-09，#287）：§8.4 在 worker 進程確定結束後才打包、另寫資料推送（暫存檔再串流）、打包內容與空 volume、terminal.json、state_out 欄位與 1–60 秒退避、清理順序。v1.23 依 E09-D072–E09-D077（E9-08，#286）：§3.3 rootfs 與 inputs 就緒且 volume 已建立才進計畫、volume 超量以一般 Stop 結束且不重啟；§5.4 inputs 檔案 0444、目錄 0555，volume 0700；§8.3 GC 保留正在拉或正在解的 input 層，以及 Pull 回傳後到 UnpackImage 結束前的策略層；§8.4 資料 artifact 的拉取、解開時機與 volume 測量。v1.22 依 E09-D066–E09-D071（E9-07，#285）：§3.3 實作重啟、退避中 `RESTARTING`、`restart_limit`、沒心跳的 `no_beat`、`shim_lost` 不重啟；§6 同一 epoch 的新 incarnation 把 bindings 的 seq 接下去加；§9.7 分階段的門檻，shim 照實記 signal，`SessionStatus` 寫 `HUNG`／`no_beat`。v1.21 依 E09-D058–E09-D065（E9-06，#284）：§3.3 拉取中維持 PENDING、永久 artifact 錯誤以 FAILED 結束、ENDED 的 terminal phase、worker 自己結束不重啟；§6 的 bindings 第一份在 Start、之後以 Command 推送；§8.3 背景拉取最多 4 個、GC keep 含非 terminal 與正在拉取的 digest，正式路徑不再有 `-worker`。v1.20 依 E09-D050–E09-D057（E9-03，#281）：§8.3 直接解壓寫檔並在 artifact 目錄記錄所用層，不再 hardlink；拒絕的 tar 項目、`os.Root`、解壓上限、`artifact_unsafe_layer`、同一進程只解一次、`GC(keep)` 不判斷最新版、inputs 共用解開函式。v1.19 依 E09-D028–E09-D034（E9-02，#280）：§8.1 的帳密檔是 Docker config.json，部署設定加 `plain_http`；§8.3 拒絕 OCI index、`contracts` 必須全含、下載前加總大小、錯誤分永久與暫時且套件不重試、暫存檔驗過才改名、快取只比大小。v1.18 依 E09-D042–E09-D049（E9-05，#283）：§3.3 寫明沒有 spec 不寫 status、terminal 不重起、phase 對到骨架狀態、`RUNNING` 只看 `Stage(running)`、shim 消失是 `shim_lost`。v1.17 依 E09-D035（E9-04，#282，取代 E09-D012）：§8 的 `contracts` 改由 sdk 嵌入 binary，`mftiko-pack` 讀出填入，不比對 sdk 版本；讀不到就拒絕打包。v1.16 依 E09-D009–E09-D027（E9-01，#279）：§3.3 加 STS agent 的 phase 與 algo 重疊；§8 加 registry 設定、只依 digest 拉、`contracts` 的來源、大小上限、GC 在 reconcile 裡、`state_out` 的 tag 與重試；§9.7 寫明 SIGKILL 之後照 `RestartPolicy`。v1.15 依 E13-D037–E13-D039（E13-07，#268）：reconcile 不等寫入完成，寫入依 region 排隊、同一個 key 只留最新值；provider region 未完成首次同步時 `bindings` 保留現有 status；home region 不一致時每個 cluster 只由 home 在那裡的 controller 寫入；舊 leader 在 lease 過期後仍可能寫入新 leader 未 fence 的 region，時間窗由 #277 關掉。§3.2、§3.3。v1.14 依 E13-D033–E13-D035（E13-06，#267）：刪完 MD、TD 需求並在 view 確認不在才刪 `SessionDemand`，任一 provider region 過舊則指派跟著等；孤兒須所有 STS region 已同步且不過舊、沒有任何 instance 有這個 session；controller 只刪需求項目與 `SessionDemand`。v1.13 依 E13-D028–E13-D032（E13-05，#266）：結束不可逆，`end_reason` 留第一次的值；同一輪 `ended_by_spec` > `deps_failed` > `deps_timeout`；`ENDED` 之後不抄 `bindings`；逾時到期即跑一輪，不等全量；過舊 region 的 `READY` 不放行 `start`，`bindings` 照抄。§3.2、§3.3、§3.5。v1.12 依 E13-D022–E13-D027（E13-04，#265）：spec 的 revision 與指派不同時不重推、不新增不刪除、不以 invalid_spec 結束；比較再忽略 `DemandEntry.spec_revision`；一開始就 `ENDED` 且沒有指派則不寫；plane 標錯也是 invalid_spec。v1.11：conformance 的 `beat` 檢查改成 hook 那一行之後 2 秒內 Beat 次數增加，合約不變（每 1 秒一則）；1 秒沒有容許誤差，合規的 worker 也會偶爾判失敗。§9.8。v1.10 依 E13-D001–E13-D011（E13-01，#262）：controller 每個 region 第一次寫入前才 fence；和 region 斷線時保持現狀（W9）；`deps_timeout_s` 從 `SessionDemand.issued_at_ns` 起算，0 取 60 秒；spec 只有 `desired_state` 可改，刪掉當成 `ended_by_spec`；不合法的 spec 以 `invalid_spec` 結束；N4 看 `WorkerStatus`；全量 resync 60 秒。§3.2、§3.3、§3.6。v1.09 依 E08-D062–E08-D064（E8-13，#237）：`hello` 從 params 解析商品、讀 Book 與 Recon、在遠離市價處掛一張限價單，`OnOrder` 確認 `ORDER_STATUS_ACCEPTED` 後撤單；`tape-keeper` 不改。conformance 檢查改到符合後面的決定，不改 SDK 去遷就舊檢查。每個 PR 用 `examples/strategies/conform` 跑完整份 Go SDK conformance。§9.8。v1.08 依 E08-D057–E08-D061（E8-15，#239）：本地訂單簿由 SDK 向 MD 的 `md.view` 要快照再套 `orderbook_delta`，不向交易所要；斷號或 `conn_epoch` 改變就重同步；`not_synced` 與其他讀取失敗沿用 E04-D024 的 1 秒起、加倍、30 秒上限退避；等快照的緩衝上限 10000 筆或 10 秒，到了就丟掉並重要，這些 delta 不是 hook；檔數用 `book.DefaultN`，與 MD conn worker 一致，不用快照窗口大小；tick 仍取自 SYM `Info` 的 `price_tick`；未同步時 `Book` 回 `(nil, false)`；`reset` 清掉本地本並重要快照。§7、§9.4 第 4 條、§9.5 第 7 條。Go 實作在 `sdk/internal/bookpath`。v1.07 依 E08-D053–E08-D056（E8-14，#238）：`Balance` 的 free、locked、prelock 互不重疊、加總為總額，由 TD 填，SDK 原樣覆蓋；Recon 整份換 OMS，該次 ReconRequest 送出之後才 Submit 且快照沒有的 pending_new 保留；Fill 不改 Ledger；讀取回傳複製且不阻塞。§7.2、§9.6 第 4 條。Go 實作在 `sdk/internal/tdpath`。v1.06 依 E08-D050–E08-D052（E8-10，#234）：`Init` 期間連不上 NATS，在 `deadline_ms` 內以退避重試，到期 `INIT_FAILED`；volume 的讀取順序是策略自己呼叫的函式，SDK 不在啟動時自動還原；原子寫入是暫存檔、fsync、rename、再 fsync 目錄。§9.1 第 4 條、§9.2 第 4 與第 9 條、§9.3 第 5 條、§9.4 第 1 條。Go 實作在 `sdk`。v1.05 依 E08-D046–E08-D049（E8-09，#233）：binding 只套用較新的完整快照，一期 selector 回 error、不解析成員；SDK 不自動要 tape、不扣住 live，策略用 `TapePage.head` 去重；`md.view` 與 `md.fetch` 等 `recv_window_ms`，逾時或無 responder 時 callback 收到 error；壞 envelope 丟掉、計入 `dropped`、寫 log、session 不結束。§7、§7.1、§9.3 第 2 條、§9.4 第 2–4 條、§9.5 第 6 條。Go 實作在 `sdk/internal/mdpath`。v1.04 依 E08-D040–E08-D045（E8-08，#232）：OMS 先做自己 algo 的單，Ledger 與完整狀態機留給 #238；第一份 Recon 扣住事件，上限 65536，滿了 FAILED；Recon 逾時或無 responder 以 1–30 秒退避重問；Submit 逾時用 recv_window_ms，標 UNKNOWN；新 incarnation 或 seq 斷號重走 Recon；第一份回覆時，扣住的較舊 incarnation 可丟、較新的再問一次；撤單逾時不標 UNKNOWN。§9.4 第 7 條、§9.6 第 1 條。Go 實作在 `sdk/internal/tdpath`。v1.03 依 E08-D028–E08-D039（E8-12，#236）：`mftiko-conformance` 拉起 worker 執行命令，fd 3 是假 shim，行程內嵌 nats-server（`max_control_line` 262144）。標準策略的行為由 `InitPayload.params` 的 JSON 控制，欄位、檢查 id、JSON 報告寫在 §9.8。`Init` 被接受前收到其他訊息或第二則 `Init` 以 `INIT_FAILED` 結束；`Init` 成功、`Start` 成功前的 `Stop` 走 `DONE`、不呼叫 `OnStart`／`OnStop`（§5.2、§9.2）。任一檢查 fail 則程序 exit 1；相依契約不在 `Hello.contracts` 才 skip。這一期只出報告，STS 部署不讀它。CI 以 fakeworker 一次一種違規驗證對應失敗。Go SDK 整套通過留到 E8-13。v1.02 依 E08-D023–E08-D026（E8-07，#231）：§9.4 第 8 條只追蹤策略 Resolve 過的商品；事件照常立即交付，不為沒見過的 UID 在背景查 SYM、不扣住事件；`Info` 回 `(symbol.Info, error)`，查不到回 error，框架不重試；已解析的商品下架時以 `GetByUidRequest` 加 `include_inactive` 重拿，保留最後一份並標為不活躍，`Info` 仍查得到。v1.01 依 E08-D018–E08-D022、E08-D027（E8-11，#235）：session worker 的行情權限精確到每個 feed，publish 是 `md.v1.view.{inst}.{topic}.{ticker}`、subscribe 是 `md.v1.f.{inst}.{topic}.{ticker}`，不再用 `{inst}.>`；`md.v1.fetch.>` 不變；td 每個 `api_id` 各展開一條；去重後排序，只列 allow；沒有帳號不給 `td.*`，沒有 feed 不給 `md.v1.f`／`md.v1.view`。`api_id`、MD instance、`session_id`、topic、ticker 含 `.`、`*`、`>` 或空白時回 error，不轉義。spec 含 selectors 回 error。E08-D027：維持每個 feed 一條權限，natsdev 產生的 server 設定 `max_control_line` 為 262144；STS 在簽發 session JWT 時檢查 CONNECT 引數，超過就拒絕這份 spec，錯誤寫明 feed 過多（§7）。v1.00 依 E08-D015–E08-D017（E8-05，#229）：TD buffer 上限是 SDK 常數 65536，不進契約，滿了以 FAILED 結束；MD ring 是一塊預先配好的 32 MiB `[]byte`，每則可變長，放不下就丟最舊的若干則直到放得下（跳過正在讀的），單則大於整個 ring 直接丟並計入 `dropped`；hook 執行超過 100ms 計一次 `hook_slow`，`hook_blocked_ms` 是目前這個 hook 已執行的時間（§9.5 第 2、5 條）。v0.99 依 E08-D011–E08-D014（E8-06，#230）：`client_order_id` 的 seq 一個進程一顆計數器，所有 algo、所有帳號共用，每毫秒 1024 筆（0..1023）；用完往前借毫秒，不設上限，`ts_ms` 可能超前牆鐘，實務上要每秒超過一百萬筆才會；時鐘倒退沿用上次的 `ts_ms`。產生器狀態不持久化，跨 incarnation 撞號由 TD 冪等處理（內容不同回 106）。Go 的產生器在 `sdk/internal/cloidgen`，把 `ts_ms` 與 seq 併成一個 uint64，以 `atomic.CompareAndSwap` 更新，不用 mutex（§2、§9.4）。v0.98 依 E08-D006–E08-D010（E8-03，#227）：`contract/wire/c4` 加 `Stopper`，在 `Exiting` 與 `Stopped` 之間呼叫；`Init`／`Start` 的 `deadline_ms` 逾時不等 hook，送 `Done(false)`、`Exiting(INIT_FAILED)`、`Stopped(false)`，exit 10，不呼叫 `Stopper`；Start 失敗（非逾時）才呼叫。`Run` 返回時 `OnStop` 的期限是 plane 在 Init 後交出的 `hook_timeout_s`（`HookTimeout`），逾時 exit 21、不送 `Stopped`，`Exiting` 的 outcome 不變；沒交出的 plane 不限時。因 `Stop`／SIGTERM 結束仍以 `grace_ms` 剩餘為期限。SIGTERM 由 worker main 的 `signal.NotifyContext` 傳入 `Serve`，`Serve` 不攔訊號。刪除 `sdk/internal/c4`（§5.2、§5.3、§9.2）。v0.97 依 E08-D005（E8-04，#228）：§9.6 加第 4 條，建議 SDK 先更新本地 OMS 與 Ledger 再交給策略。v0.96 依 E08-D003（E8-02，#226）：`stsctl.InitPayload` 加 `recv_window_ms`、`hook_timeout_s`，是 STS agent 解析後的實值，不會是 0（§6.1、§9.3 第 1 條）。v0.95 依 E06-D038、E06-D039：成交由 account worker 發在 `td.evt`，目前沒有人落庫，由誰落庫見 §10 P18，不會是 TD agent；TD agent 沒有 NATS user，dev 不發它的 creds。v0.94 依 E06-D035–E06-D037（#200）：事件連線快到 `MaxLifetime` 時先接後斷，換完跑一次 recon，reason 是 `RECONNECT`，期間不報 `DEGRADED`；下單連線的換線不 recon（§6.3，修改 E06-D014）。v0.93 依 E06-D034：`td.proto` 定案，從 `breaking.ignore` 移出，§1 改回定案。v0.92 依 E08-D066：`read.proto` 定案，從 `breaking.ignore` 移出，§1 改回定案。v0.91 依 E06-D034（E6-17，#220）：比照 E6-15 分兩個 PR。#242 刪項目、照 E06-D033 不留 `reserved`，`td.proto` 仍留在 `breaking.ignore`，§1 仍是草案；移出清單與 §1 定案是 #242 合併後的後續。v0.90 依 E08-D066：比照 E6-15 分兩個 PR。#241 刪欄位、照 E08-D065 不留 `reserved`，`read.proto` 仍留在 `breaking.ignore`，§1 維持草案；#241 合併後另開小 PR 把 `read.proto` 移出清單、§1 改回定案。v0.89 依 E08-D003：`orderbook_delta` 不進 prehook，SDK 一律套進本地 book，只有呼叫 `OnBook` 受 `recv_window_ms` 管；prehook 的 `now` 在 dispatcher 取出時取（§7.1、§9.5 第 4 條）。v0.88 依 E08-D003 補上 session worker 結束的順序：先送 `Exiting`，`DONE`、`FAILED` 交付完 TD buffer 再跑 `OnStop`，`CRASHED` 不交付；`grace_ms` 管整個收尾；沒有 `Stop` 的結束，`OnStop` 套 `hook_timeout_s`（§9.2 第 5、6 條，§9.5 第 5 條）。v0.87 依 E08-D004 定案 P15：策略 API 以 UID 為商品身分，ticker 只在 `OnInit`、`OnStart` 的 `Resolve` 出現；§9.4 第 8 條改成只追蹤策略解析過的商品。v0.86 依 E08-D065：每一則行情的 payload 帶商品的 UID，payload 裡沒有 ticker 字串：`FeedEvent.uid`、`BookSnapshot.uid`、`FetchReply.uid`，`md.fetch` 的請求以 UID 指定商品。subject 不變。`read.proto` 回到草案，E8-01 改完再定案。v0.85 依 E06-D033：`td.view` 的 OMS 與帳本查詢換成一個 `ReconRequest`，回一份 `Recon`；拿掉 `Submit.algo_id`、`Cancel.algo_id` 與 104，TD 不解碼 `client_order_id`。`td.proto` 回到草案清單，E6-17 改完再定案。v0.74 依 E04-D058、E04-D059：tape 的 256 MiB 是這個 worker 全部 tape 記憶體，耗盡時回收最舊的 64 KiB chunk；大於 32 KiB 的事件改記 gap。v0.3 把控制面改到 etcd（E00-D004），依賴改成 agent 層級的 lease（E09-D001），shim 與 worker 之間加入生命週期動詞（E01-D007），資料面拿掉給策略看的可用性廣播（E08-D001）。v0.4 依 E00-D005 改成每個 region 一個 etcd cluster：路由函數、每個 cluster 各自的 writer key、版本號不依賴 etcd revision；並依 E09-D002 加入策略 artifact 的格式（§8）。v0.5 依 E06-D001 加入歷史補正：`AccountSettings` 加 interval 與手動觸發，TD agent 訂閱 `td.evt` 落庫，`Fill.fill_id` 規定為交易所的 trade id。v0.6 依 E04-D002：md.proto 加 `OrderBookDelta`，新增 `read.proto`（`md.view`、`md.fetch`），tape 不再用 Redis（拿掉 `tape_url` 與 `StandingSubscription.record`）。v0.7 依 E01-D006：行情的 subject 一律由 MD agent 給，`SelectorBinding` 加 `subject_prefix`。v0.8 依 E09-D003 拿掉 `stsctl.SubscribeRequest`：一期策略完全宣告式。v0.9 依 E09-D004 加入 session volume 與資料 artifact：`SessionSpec.inputs`、`Limits.volume_mb`、`SessionStatus.state_out`、兩個環境變數、§8.4。v0.10 依 E08-D003：`md.f` 加 envelope（`seq`、`conn_epoch`、`md_ts_ns` 從 `Meta` 移過去），拿掉 `Delivery`，加 `SessionSpec.recv_window_ms`、`Limits.hook_timeout_s`、`QueueStat.max_age_ms`。v0.11 依 E06-D002：加 `algo_id`（由 spec 在每個帳號上宣告，可以多個，TD agent 以 lease 檢查衝突），`client_order_id` 的 session 欄位換成 algo，`CancelSession` 換成策略自己發的 `BatchCancel`，STS agent 不再有 `td.order` 的權限。v0.12：`client_order_id` 改成 `ver(4) | algo(10) | ts_ms(40) | seq(10)`。v0.13 依 E04-D003：MD 連線的身分改成 `(venue, route, n)`，endpoint 變成 `mdctl.InitPayload.url` 這個參數，atom id 拿掉 endpoint。v0.14 依 E06-D003：`td.evt` 的 `AccountReset` 換成帶快照的 `Recon`，TD 降級時拒新單、放行撤單。v0.15 依 E09-D005：只有一層 linger，連線在最後一個 atom 退訂時就停；lease 的 TTL 統一 60 秒。v0.16 依 E04-D004 拿掉常駐訂閱（`StandingSubscription` 與 `/md/{inst}/standing/`）：MD 的 owner 只有 session 的 lease 項目。v0.17 依 E06-D001：`tdctl.Report` 加 `first_submit_ns`，backfill 的範圍從下單決定。v0.18 依 E09-D006：session worker 的 NATS 憑證每個 session 一份（`stsctl.InitPayload.nats`），權限見 §7。v0.19 依 E08-D002：一期只做 Go SDK，拿掉 Python 綁 Go 的設計；新增 §9，寫明其他語言的 SDK 要遵守的契約，以及 STS agent 以 `Beat` 逾時判定 `HUNG` 的保險。v0.20 依 E02-D002：UniversalTicker 是佔位，經 SYM 解析之後才決定訂閱什麼；atom id 改成 `<venue>:<route>:<channel>`；加入 topic 表與 SYM 的契約（§7.3，`mftiko.sym.v1`）。v0.21 依 E03-D001：帳號種類和 venue 分成兩個 enum，`state.v1.Account.venue`、`tdctl.InitPayload.venue` 改為 `kind`；BinancePM 是帳號種類，不是 venue。v0.22 依 E01-D006：incarnation 存在不綁 lease 的 `/{plane}/{inst}/incarnation/{h}`，spawn 前以 txn 取號（§3.2 W6）。v0.23：W4 的 watch 改從 list 的 revision（含）開始，不再加 1。v0.24 依 E09-D007–E09-D008、E00-D006–E00-D007：控制平面分成 API server 與 controller；跨平面的依賴改由 controller 以宣告式的需求表達，不綁 TTL（E09-D001、E09-D005），lease 項目改名需求項目，key 拿掉 `{sts_inst}`；新增 STS 的指派 `/sts/{inst}/demand/{session_id}`，Gate 與綁定的整理移到 controller；ack 由 controller watch；SYM 改成啟動時整表載入、跟著變更重載，使用者是 STS、MD、TD；三種 worker 都從 artifact 起（§8）；契約分成草案與定案（§1）；session 的宣告抽成 `mftiko.session.v1`，`stsctl.v1` 不再 import `state.v1`，改用自己的 `BindingState`、`Universe`；`Side`、`OrderType`、`TimeInForce` 移到 `common.v1`，`td.v1` 不再 import `md.v1`。v0.25 依 E00-D004：etcd lease 只有選主 session 一種；`AgentRecord` 綁在它上面，agent 在不在就看它；ack、`WorkerStatus` 不綁 lease，由 agent 自己維護（§3.2 W7）。v0.26：W1 由 etcd 的 auth 與 RBAC 強制，角色表由 instance 清單產生（§3.2 W1）。v0.27：shim 的啟動參數 `Launch` 由 agent 經 shim 的 stdin 送入，欄位由 artifact 的 manifest 換算而來（§4.6、§8.3）。v0.28：C3 的 server（E1-09）：`Launch` 加 `work_dir`，socket 的權限、只收同一個 uid 的連線、殘留與重複的處理（§4.1）；attach 的檢查順序、shim 記住接受過的最大 epoch、錯誤碼表、major 沒有交集時只能 `Signal` 與跨 major 不變的欄位（§4.2）；worker 被 reap 之後 `Signal` 回 `exited`（§4.3）；新增 §10 P12。v0.29：生命週期指令（E1-11）：shim 記下的階段 `Phase` 放進 `Attached`，`Init`、`Start` 只在對應的階段接受，`Stop` 的計時與重複的 `Stop`、`Release` 的條件、shim 自己收到 SIGTERM 時的 grace，錯誤碼加 `worker_busy`（§4.2、§4.3）；`cred` 的 uid 和 shim 不同而 shim 沒有 `CAP_KILL` 時不 spawn（§4.6）。v0.30：worker 的輸出（E1-14）：`Launch.output`，檔案放在 `${WORK_DIR}/log/{plane}/{h}.stdout`、`{h}.stderr`，依大小輪替，寫不及時丟棄並在檔案裡註明，不讓 worker 阻塞（§4.5 S4、§4.6）。v0.31：事件緩衝與補送（E1-12）：只有進環狀緩衝的事件有 seq；`Ack` 釋放已確認的事件，環的 1024 則只算未確認的；`gap` 只標在 agent 要的事件被溢出丟掉時；attach 之後先送最新的 `Report` 再補送；控制者換人或離開時，shim 對 worker 送 `Controller`；agent 送完指令就關閉連線時，已送出的指令照樣執行（§4.1、§4.2、§4.4）。v0.32：結束檔與 `Exited`（E1-13）：新增 `ExitRecord`；`ExitInfo` 的合成規則（code、signal 一律依 wait status，outcome、reason 有 `Exiting` 就依它，沒有就依 exit code）；reap 之後讀完 fd 3 才記錄，記錄完才是 `EXITED`、才接受 `Release`；有前一個 incarnation 沒收走的結束檔時 shim 不啟動（§4.3、§4.5 S3、§4.6、§5.3）。v0.33 依 E01-D008：agent 以快照恢復，事件只是通知；`Attached` 加 `exiting`、`exit`，且 `next_seq` 是快照的時間點；`Ack` 不是提交（§4.4）。v0.34 依 E02-D003：幣與數量的單位。qty 的單位是 `contract_value_ccy`（張數 × `contract_size`）：linear 與期權是 base，inverse 是 quote，不是張數；`price_ccy` 是 price、`price_tick` 與權利金的幣，現貨與期貨（含 inverse）是 quote，幣本位期權是 base，U 本位期權是 quote；`settlement_asset` 是損益結算幣，不是保證金幣，三個欄位由 adapter 從原生欄位填，下游不推導。別名只在 SYM 收（一律大寫，例如 XBT→BTC），先正規化再判定 quanto 再推 ticker；strike 先依 `spell_strike`（`6400.0` 與 `6400` 是同一個 ticker）。`USD`、`USDC`、`USDT` 不合併，報價 USD 而結算 USDC 是 quanto，一期不入庫、需求 `REJECTED`。狀態 enum 暫定（`PRELISTING`、`TRADABLE`、`HALTED`、`SETTLING`、`EXPIRED`、`DELISTED`、`UNKNOWN`），契約仍是 `bool active`，交易路徑只接受 `TRADABLE`。SYM 的 listing 預定分兩張表：活躍表是狀態還會變的（`PRELISTING`、`TRADABLE`、`HALTED`、`SETTLING`、`UNKNOWN`），Resolver 與熱路徑只讀它；終結表是 `EXPIRED`、`DELISTED`，狀態不再變，不再刷新，給歷史查詢，可以歸檔；搬過去時 UniversalTicker 字串不變。這一版不拆表。UniversalTicker 只給人寫 spec；系統內部用 UID，是兩張表的主鍵，跨表唯一，搬表時不變，下架再上市拿新的 UID。`SymbolInfo` 加 `uid`（寬度暫定，契約暫用 `uint64`，0 不分配）與 `GetByUidRequest`。寬度、分配方式、重啟是否沿用還沒定；建議方向是一條 Postgres sequence（例如 `symbol_uid_seq`）餵兩張表的 `uid` 主鍵，`symbol_filter` 以 uid 為鍵，終結時整列連 uid 搬走（§10 P13），這一版不實作。NATS subject 用人讀的名字，不用 UID；確切拼法還沒定（§10 P14），這一版仍是 `md.f.{inst}.{topic}.{ticker}`。策略 hook 看 ticker 還是 UID 還沒定（§10 P15）。`td.order` 等仍是 ticker。`td.proto` 的數量欄位註上單位（§7.2、§7.3）。v0.35 依 E01-D009：需求過舊（`LastContact` 超過門檻，預設 15 秒）時，agent 不依需求停 worker、替換、推 live config，也不寫 `WorkerStatus`；重啟結束的 worker 與送 `Start` 由各平面的 Policy 決定（§3.2 W8）。v0.36 改寫 §10 P13：UID 由 SYM 分配，是隨機、唯一、永不重用的整數，不是單調序號，也不是 Postgres sequence；跟列一起持久化，重啟與重載不變，下架再上市拿新的，碰撞就重試。契約型別是 `uint64`，0 非法。寬度與範圍仍開放，Postgres BIGINT 有號，建議 `1..2^63-1`。`symbol_filter` 也分活躍表與終結表，終結時跟列一起搬。SYM `List` 以 offset＋limit 分頁，跨頁不一致可以接受。`Universe.current` 是 selector，尚未定，不在 E02-D003；selector 沒有 UID。P14、P15 仍開放。v0.37：agent 起 shim 的方式（E1-15）：開新 session、shim 的 log 接到 `${WORK_DIR}/log/{plane}/{h}.shim.log`、`Launch.env` 最後由 agent 補上身分變數（§4.6）。v0.38：同一個 worker key 至多一個存活的 incarnation（E1-16）：上一個沒有結束紀錄（shim 不見了）時，agent 以 pid 加 start_time 確認它已經不在，才起下一個；pid 被重用或成了 zombie 都算不在（§4.6）。v0.39：Beat 逾時（E1-18）：agent 記下每個 worker 最後一次 `Beat`，超過平面 Policy 的逾時就通知 Policy，每段沉默一次，由 Policy 決定要不要停掉它（§4.4）。v0.40：啟動時收養（E1-17）：新的 term 在第一次 reconcile 之前掃 `run/{plane}/` 的 socket 與結束檔，逐一 attach；attach 不成的保留 `WorkerStatus`、不起新的 incarnation、定期重試；shim 已不在的結束檔當成已結束的 worker；收養後依 etcd 把 live config 再推一次，暫行到 E1-22 以 worker 回報的 digest 比對（E01-D011，§4.6）。v0.41 定案 symbol UID 的寬度與範圍（§10 P13、E02-D003）：契約型別 `uint32`，範圍 `1..4294967295`（`1..2^32-1`），0 非法。Postgres 欄位是 `bigint`，`CHECK (uid BETWEEN 1 AND 4294967295)`。v0.42 依 E2-03：`migrations/0002_symbol` 改成活躍表 `symbol_active` 與終結表 `symbol_terminal`，主鍵是 uid；`symbol_filter_active` 與 `symbol_filter_terminal` 跟列一起搬。活躍表以 generated column 拆出 venue、category，`UNIQUE (venue, category, exch_ticker)` 與 `universal_ticker` 唯一只在活躍表。加 `contract_value_ccy`、`price_ccy`，結算欄位仍叫 `settle`。strike 入庫前去掉尾端的零。`symbol_revision` 記下每個 `(venue, category)` 的 revision，通知的訊息仍見 P7。契約的 `active` 仍是 bool。另加 symbol_uid（主鍵 uid，列不刪）：兩張 listing 與兩張 filter 的 uid 參照它，分配先插入 symbol_uid，撞 unique 就重抽，歸檔或刪列之後也不會再抽到同一個 uid。symbol_reject_shared_uid 仍在，因為登記表擋不住兩張 listing 同時持有同一個 uid；搬表在同一個交易裡先刪活躍列再插入終結列。uid 是 BIGINT，CHECK (uid BETWEEN 1 AND 4294967295)。契約型別見 P13。v0.43：agent 在任何一個 shim 收到 `Preempted`，就當成自己的 term 已經結束：立刻退出，不把那個 worker 當成失聯，不 Release，也不寫 `WorkerStatus`（§4.2，E1-20）。v0.44 依 E01-D011：live config 改由 C3／C4 的 `Live` 推送（帶 digest），worker 套用之後回 `Applied{digest}`，`Init` 帶 `live_digest`；shim 把最新的 `Applied` 記在 `Attached.applied_digest` 並放進事件環；agent 以它判斷 worker 手上是哪一份，收養後不再無條件重推（§4.3、§4.4、§4.6、§5.2、§9.2，E1-22）。v0.45：`SymbolInfo` 的 `bool active` 改成 `SymbolStatus`（`SYMBOL_STATUS_UNSPECIFIED = 0`，以及 `PRELISTING`、`TRADABLE`、`HALTED`、`SETTLING`、`EXPIRED`、`DELISTED`、`UNKNOWN`）。`UNSPECIFIED` 非法、不可交易、不入庫；只有 `TRADABLE` 可交易；對不上的原生狀態是 `UNKNOWN`。列舉仍暫定，契約已改用這個 enum。活躍表與終結表的 CHECK 不變。SYM 在 `Validate` 之前套資產別名（`XBT`→`BTC`），`exch_ticker` 維持交易所拼法。v0.46 依 E2-08：SYM 在 subject `sym` 上回答 Get、GetByUid、List、Reverse、Refresh。成功是 `Reply`。業務錯誤 `invalid`、`not_found`、`unavailable` 走 natsx 的 error reply（option A），不填 `Reply.error`。`SymbolInfo` 加 `contract_value_ccy`、`price_ccy`，結算欄位仍叫 `settle`。`include_inactive` 預設只讀活躍表。`List` 維持 offset＋limit，每頁最多 500 筆，回覆小於 1 MiB。v0.47 依 E2-08 定案查詢。同一 ticker 或交易所拼法同時在活躍表與終結表時回活躍列（下架再上市會同時存在）。只有終結列、而且多於一列時，取 `updated_at_ns` 最大者，相同再取 uid 最大者。`ReverseRequest` 加 `include_inactive`，預設 false，只讀活躍表；設了才在活躍表沒有時讀終結表，回該列原本的 uid。`List` 的 `limit` 為 0 時是 500，大於 500 是 `invalid`，不截短。一頁 protobuf 達到或超過 1 MiB 是 `unavailable`，不改成較短的一頁。`invalid`、`not_found`、`unavailable` 的原因都寫出欄位、值與為什麼。`RefreshResult` 的 map key 是 `venue/category`。`-feeds` 只決定這個行程刷新哪些 feed；讀取查整庫。文法正確但沒有列的 venue，List 是空清單（`total` 0）。刷新一個這個行程沒有的 canonical venue 是 `invalid`；venue 拼法不合文法也是 `invalid`。v0.48 依 E00-D008：十進位數改成 `double`。`md.v1`、`td.v1`、`sym.v1` 的價格、數量、金額、手續費、費率、greeks、`contract_size`、strike、filter 的界限，都從 `string` 改成 `double`，optional 的仍是 optional；`OrderBookDelta` 以 qty 0 刪除價位。`client_order_id` 仍是十進位字串（§2、§7.2、§7.3）。v0.49 依 E2-09 定案 P7：revision commit 之後，SYM 發 `sym.changed.{venue}.{category}`，內容是 `Changed{venue, category, revision}`。venue 與 category 用人讀的名字，不用 UID。整體 topic 拼法仍見 P14，P14 定案時這個 subject 可能改名。經 NATS 的 Resolver 只以 `List` 分頁載入活躍表，索引與進程內 Resolver 相同（UID → Info、ticker → UID、ExchKey → UID），整份快照一次換上。`include_inactive` 直接問 SYM，不進快取。漏收時約每 5 分鐘以 `RevisionsRequest` 比對全部表的 revision，NATS 重連時也比一次，落後就重載那張表。`sym` 另回答 `Revisions`。session 的 subscribe 加上 `sym.changed.>`（E09-D006）。v0.50 依 E03-D002：exchange 的 adaptor 是 sans-I/O 的 codec。REST 的方法回傳 `Call`（`HTTPRequest` 加上解析回應的 `Parse`），分頁是 `Page`，由 worker 經傳輸執行；adapter 不連線、不讀時鐘、不重試。錯誤加 `ErrAuth`、`ErrUnknownOutcome`。技術棧是 coder/websocket、fasthttp、sonic，都不出現在 adaptor 的介面裡（§1）。v0.51 依 E03-D003：WS 下單。exchange 加 `TradeStream` codec：`Dial` 送 logon，`Submit`、`Cancel` 以 worker 的 id 編成 frame，`Decode` 以 id 交回答；codec 把讀回答所需寫進交易所的請求 id，不靠記憶。連線也帶私有事件時不另開 `PrivateStream`。逾時與斷線未回答的請求是 `ErrUnknownOutcome`（`exchange.Inflight`）。`Account.NewTradeStream`，不走 WS 下單時是 `ErrUnsupported`（§1）。還沒定的寫在 [§10](#10-待定)。v0.52 依 E2-10：`sym.proto` 定案（E00-D007），從草案清單移出，`buf breaking` 開始檢查它。v0.53 依 E3-17：exchange 的 adaptor 介面定案（E00-D006、E03-D002、E03-D003）。它是 Go 介面，沒有 proto，不進 `buf breaking`。交易面是 `Account`，`AccountKind` 是註冊 struct。enum 由 exchange 自持，數值與 `common.v1`、`td.v1` 對齊。v0.54 定案 P6、P9：`DEAD` 只在放棄重拉時寫，`BACKOFF` 期間需求是 `PENDING`，`LOST` 維持最後一次的狀態（§3.5）。MD、TD 每次 spawn 取當時的最新版，不在 controller 或 etcd 釘版本；跑著的進程保持原 binary，換 agent 不換 incarnation。E9 之前執行這個 repo 建出的 binary（§8、E01-D006、E09-D002）。同一個 session 重拉仍用 spec 釘住的策略 digest。v0.55 依 E04-D005–E04-D011：`md.f` 的 v1 envelope 固定 40 bytes、little-endian，用 `encoding/binary` 讀寫，不用 unsafe。拿掉 `len`：長度由版本決定，offset 1 到 7 保留且必須為 0。欄位是 `version`、`md_ts_ns`、`conn_epoch`、`seq`、`digest`（正規化 payload 的 xxHash64，seed 0，不含 envelope）。不認識的版本、保留 byte 不是 0、長度不足，讀取端拒收（§7.1、§9.4）。v0.56 依 E04-D012–E04-D017：dev NATS 用 operator／account JWT 與 full resolver（單台、不開 TLS）。MD 與 md.fetch 的權限、平台 inbox 前綴寫在 §7。多 region 的拓撲還沒定（§10 P16）。v0.57 依 E04-D018–E04-D023：`md.fetch` 的 subject 改成 `md.fetch.{venue}`。K 線超過單頁時以 `endNs` 往回分頁，單次 1 到 5000 根，回覆在 1 MiB 以下。用量達到設定的閾值回 `rate_limited`，不排隊、不重試、不快取。ticker 只解活躍表。執行檔是 `cmd/mftiko-mdfetch`。session 的 publish、md.fetch 的 subscribe，以及 SDK 的 fetch 路徑見 §7、§9.4。v0.58 依 E04-D020：`exchange.Used` 加 `ResetAt`（計數器歸零的絕對時間），`Usage` 多收回應時間。Binance 依窗口對齊下一個邊界，Bybit 讀 reset timestamp。`md.fetch` 在 `ResetAt` 讓用量作廢；429 與 418 依 `Retry-After` 停送，429 沒有時等到 `ResetAt`，再沒有才用可設定的保守預設。418 期間不送請求、不探測。各 venue 的真實窗口與標頭留到 E4-09 到 E4-11（§1、§7）。v0.59：`mdctl.InitPayload` 加 `conn_epoch`。它是上次上報的號，0 表示還沒有上報過，第一次撥號用 1。重連與新行程的第一次撥號都先把新號寫進 `Report`，寫完才撥，`md.f` 才用這個號。撥不上不消耗。不寫 etcd（§6.2，E04-D009）。v0.60 依 E06-D004–E06-D009（E6-01）：連線與重建是 TD 的事，STS 是最後一道防線；`td.order` 逾時不再轉成 1xx，SDK 交出 `ORDER_STATUS_UNKNOWN`，不查、不重送；交易所沒有回答的單由 account worker 過了請求有效期之後以 `client_order_id` 主動查，下單與撤單一律帶有效期，同一個 incarnation 裡以 cloid 冪等；`td.view` 只讀本地快照，槓桿讀本地快取，回覆帶狀態、incarnation 與 seq；一期只支援單向持倉（`hedge_mode`）；TD 的 Policy 與 MD 相同，`ErrAuth`、`hedge_mode` 不重拉；新增 §10 P17（§7、§9.4）。契約的改動在 E6-02。 v0.61 依 E04-D024–E04-D029：conn worker 維護本地訂單簿。`orderbook` 推 top-N，有變才推；`orderbook_delta` 推正規化增量，第一次成功的快照與重抓都是 `reset`。SnapshotREST 在進程內抓一張 Depth，之後只套增量，不自己重抓。重抓只因斷號或 checksum 失敗。快照價格範圍以外的檔照常推，之後的 `md.view` 也照回。HTTP 失敗從 1 秒指數退避到 30 秒；429 與 418 依 `Retry-After`，沒有就依這次回應的 `ResetAt`，再沒有用 `-rate-hold`（預設 1 分鐘）。緩衝上限預設 10 秒與 10000 筆。N 與緩衝上限在 `InitPayload`，`exch_ticker` 在指派上。SnapshotStream 不打 REST。這兩個 feed 的交易所序號不進 envelope 與 payload（§6.2、§7.1）。 v0.62 依 E04-D030–E04-D033：本地訂單簿改成 `sdk/book` 的刻度環，環長預設 2048，須為 2 的冪。`price_tick` 在指派上，從 SYM 的 price_tick 於載入 spec 時抄上；缺或小於等於 0 則這本簿只記日誌、不維護。`orderbook_delta` 原樣轉發增量，不預先過濾；窗外的檔在套用時丟掉，視窗滑動不重抓。`orderbook` 的 top-N 只在增量碰到 top-N 時重算。`reset` 與之後的 `md.view` 都是窗內的 book。 v0.63 依 E04-D034：SnapshotStream（Bybit、OKX）在斷號或 checksum 失敗時從已確認的訂閱拿掉該 channel，經既有的速率限制先退訂再訂閱，不拆連線。每一本簿自己以 1 秒起、加倍、上限 30 秒退避。下一則串流快照是 `reset`。v0.64 依 E06-D010–E06-D011（E6-02）：`td.order` 的回覆只有 ack 或本地拒絕（`OrderReply{accepted, code, reason, client_order_id}`），之後的狀態一律從 `td.evt` 拿；單的每一次變化都是一則 `OrderUpdate{order, cause, code, reason}`，拒單與撤單被拒也是，拿掉 `OrderAck`、`BatchCancelResult`、`OrderReject`、`CancelReject` 與 `Order.reject_reason`，`BatchCancel` 拿掉 `timeout_ms`；`OrderStatus` 改成單在交易所那一側的狀態並重新編號：加 `ACCEPTED`（上簿），`NEW` 只表示交易所收到、當下沒拒；拿掉 `PENDING_CANCEL`，撤單在途改成 `Order.cancel_sent_ns`，撤單被拒只清掉它；`OrderCause` 加 `ACKNOWLEDGED`；撤單沒有回答時不記成 `UNKNOWN`（修改 E06-D005）；同一次變化只發一則。1xx 有了名字（`RejectCode`），只列一期會碰到的：101 `ACCOUNT_OFFLINE` 到 108 `RATE_LIMITED` 是本地拒絕，120 `NOT_PLACED` 是查單後確定沒下成（§7.2）。商品欄位從 ticker 字串改成 UID（`uint32`，E02-D003），含 `tdctl.Report.first_submit_ns` 的 key。`td.view` 的 `state`、`reconciled_at_ns`、`incarnation`、`seq` 放在 `ViewReply` 上；`AccountState` 從 `tdctl.v1` 移到 `td.v1`；`EnsureLeverageRequest` 改成 `LeverageRequest`，`LeverageInfo.leverage` 改成 optional；`LedgerViewRequest` 可依 UID 篩選；`OmsViewRequest` 拿掉 `session_id`。account worker 每個 `api_id` 一份 NATS 憑證，由 TD agent 簽，經 `tdctl.InitPayload.nats` 送進去，inbox 前綴 `_INBOX_td_{api_id}`；TD agent 一份 instance 憑證，inbox 前綴 `_INBOX_td`（§5.4、§6.3、§7）。v0.65：conn worker 在 Init 載入自己那個 venue 的活躍表，訂閱 `sym.changed`，之後從這份記憶體讀 `exch_ticker` 與 `price_tick`。MD user 的 subscribe 加上 `sym.changed.>`（E04-D015、E04-D026、E04-D033）。v0.66 依 E06-D001：TD agent 不查 SYM。歷史補正的交易所讀取是無狀態服務，比照 md.fetch，subject 是 `td.backfill.{venue}`。服務載入連得到的 venue 的活躍表並反查；TD agent 排程、落庫，把解開的憑證放進該次請求。v0.67 依 E06-D012（E6-05）：`exchange.AccountSnapshot` 加 `HedgeMode`，帳號在任何地方是雙向持倉就是真，worker 在每次 recon（含 `Start` 的第一次）檢查；真實 adapter 讀持倉模式在 E6-16。`exchangetest` 加假帳號 `AccountVenue`。v0.68：`mdctl.Report` 的 `atoms` 改成 `feeds`（`FeedStatus`）。conn worker 每次上報都帶目前的 `conn_epoch` 和每一筆 `topic.UniversalTicker` 的狀態。不在活躍表或這條 route 訂不了是 `REJECTED`，agent 照寫；在表上但不是 `TRADABLE` 是 `PENDING`；channel 被交易所 ack 後，掛在上面的 feed 是 `SUBSCRIBED`，worker `RUNNING` 時 agent 寫 `READY`（E04-D026、§3.5、§6.2）。v0.69 依 E06-D013（E6-04）：`Account.sealed_credentials` 的格式定案：每個 TD instance 一對 X25519 金鑰，NaCl sealed box 前加版本與收件公鑰的 8 bytes 指紋；明文是新的 `state.v1.AccountCredentials`，連 `api_id`、`kind` 一起封，解開後比對；解不開的三種 reason。封裝工具是 `cmd/mftiko-seal`（§3.6）。 v0.70 依 E04-D035–E04-D052（E4-06）：一個 feed 一個 tape ring，讀取無鎖；`md.view` 的 tape 不帶 envelope，分頁帶 `head`、`since_ns` 與 gap 的 `last`／`first`；book 回現在的窗內全本，未同步是 `not_synced`。`InitPayload` 加 tape 的三個上限。接 live 以 `head` 對齊，不必等第一筆（§6.2、§7、§7.1、§9.4）。 v0.71 依 E04-D053–E04-D054（#180）：md.f 不再有 top-N。拿掉 OrderBook 與 FeedEnd，FeedEvent 的 field 4、100 reserved；InitPayload.book_depth reserved。book topic 只剩 orderbook_delta。寫 orderbook 的設定或訂閱回 invalid，不換成 delta。SnapshotREST 抓 BookSync.Depth()，不再因為 N 大於檔數而退出。exchange.Sink 拿掉 FeedEnd（E04-D054）。 v0.72 依 E06-D014（E6-06）：account worker 的 Init、Start、Report 與連線角色：只有事件連線決定 `DEGRADED`，計畫性換線先接後斷，reason `auth`、`hedge_mode`、`kind_unsupported`、`stream_lost`；一期不跑交易多個 venue 的帳號種類（BinancePM）；endpoint 是 worker 的旗標（§6.3）。 v0.73 依 E04-D055–E04-D057（#181）定案 P14，並從 §10 移出：行情 subject 是 `md.v1.f.{inst}.{topic}.{ticker}` 與 `md.v1.view.{inst}.{topic}.{ticker}`，`inst` 保留、是字串、不綁 region；版號在 subject 前段；行情 subject 不帶 venue；ticker 不轉義；topic 是 `exchange.Topic` 的字串。`md.fetch` 改為 `md.v1.fetch.{venue}`。變更通知改為 `sym.v1.changed.{venue}.{category}`，不帶 inst。請求 subject 仍是恰好 `sym`。§7 的權限表改用這些 subject。改名、權限與 creds 的實作在 #194。 v0.75 依 E06-D015（E6-07）：OMS 只放活著的單，`OmsViewRequest.settled` 不再有作用；槓桿快取取自持倉的 leverage；recon 期間的事件先排著、快照之後重放；斷線期間消失的掛單記成 `UNKNOWN`；account worker 從 Init 起連 NATS 並回答 `td.view`（§6.3、§7.2）。 v0.76 依 E04-D060（#152）：刪掉 `mdctl.proto`、`md.proto` 的 `reserved`，現有欄位號碼不重排。`read.proto` 沒有 `reserved`。三份仍在草案清單，§1 仍是草案。移出清單並把 §1 改成定案，是這版合併之後的後續。 v0.77 依 E04-D060（E4-12，#152）：`mdctl.proto`、`md.proto`、`read.proto` 定案，從草案清單移出。`AtomAssignment.record` 保留且仍忽略。 v0.78 依 E06-D016（E6-10）：td-agent；`tdctl.InitPayload` 加 `rest_url`、`stream_url`、`simulated`，由 td-agent 依帳號種類給；`AccountState` 拿掉 `UNAVAILABLE`（reserved 3），持倉模式只在 Start 檢查；`algo_ids` 的重疊由 STS agent 檢查，TD 不檢查（§3.6、§6.3、§7.2）。 v0.79 依 E06-D017（E6-16）：`exchange.Account` 加 `QueryOrder`，以 `client_order_id` 經 REST 查單，交易所說沒有這張單時是 `exchange.ErrNotFound`。`AccountConfig.Validity` 是請求有效期（預設 5 秒、上限 60 秒）：Binance、Bybit 的 `recvWindow`，OKX 下單撤單的 `expTime`。`Snapshot` 讀持倉模式：Binance UM `positionSide/dual`、OKX `account/config` 的 `posMode`、Bybit 掛單與持倉的 `positionIdx`。`exchangetest.AccountVenue` 可查單，並以 `Outcome.Late`、`Arrive` 模擬晚到的請求。 v0.80 依 E06-D018–E06-D024（E6-08）：`Submit` 與 `Cancel` 加 `recv_window_ms`（0 用 TD instance 的 `-validity`，預設 5 秒；超過 60 秒壓到上限；時鐘誤差是 `-clock-skew`，預設 1 秒）。cloid 冪等只記在這次執行的記憶體（24 小時或 10 萬筆，先到者），不持久化；同 cloid 內容不同回 106，內容相同回原結果、不送出。`OrderRate` 用到 90% 回 108。查單失敗從 1 秒加倍到 30 秒，超過 5 分鐘帳號 `DEGRADED`（reason `query_failed`），查單有結論且事件連線在就回到 `READY`。`UNKNOWN` 可以用 cloid 撤。`TradeStream` 不可用時改走 REST，不拒單。E06-D020 修改 E06-D017：有效期可以在每一筆請求上。 v0.81 依 E06-D025–E06-D028（E6-09，同日修訂）：OMS 與交易所之間（事件、recon、查單）以 `order_id` 對單，沒有 client id 的單仍以 `order_id` 追蹤；系統裡面（策略、`td.order`、`Cancel`、`BatchCancel`、`td.view`、向外的 `OrderUpdate`）以 cloid 為鍵。`Cancel` 與 `BatchCancel` 只收 `client_order_id`（`order_id` 欄位保留），OMS 送出時換成那張單的 `order_id`。`BatchCancel` 是一筆交易所批次撤單，不挑單、不檢查歸屬、不分批、不排隊、不重試。`CancelBatch` 為 1 時本地拒絕。長過上限仍送出，交易所的拒絕原樣回報。一批算 `OrderRate` 的一筆。商品解不出來只影響那一筆。解不開成平台 cloid 的不屬於任何 algo。一次撤掉某 algo 的全部掛單改由 STS SDK 做。cancel-on-disconnect 不接。 v0.82 依 E06-D029–E06-D031（E6-15，#175）：刪掉 `td.proto` 的 `reserved`，現有欄位號碼不重排。`tdctl.proto` 沒有 `reserved`。兩份仍在草案清單，§1 仍是草案；移出清單並把 §1 改成定案，是這版合併之後的後續。`ViewReply` 加 `cancel_batch`，每一則 `td.view` 回覆都帶這個帳號的 `Limits.CancelBatch`（1 表示沒有批次撤單），策略的 SDK 照它拆批。`AccountSettings` 的補正 interval 與手動觸發，以及 `td.backfill` 相關欄位（含 `Report.first_submit_ns`）照現狀保留。 v0.83 依 E06-D032（E6-15，#175）：拿掉 `OmsViewRequest.settled`（欄位 2），改成 `reserved 2` 與 `reserved "settled"`，`algo_id` 仍是 3。 v0.84 依 E06-D029（E6-15，#175）：`tdctl.proto`、`td.proto` 定案，從草案清單移出，`buf breaking` 開始檢查。`OmsViewRequest` 的 `reserved 2` 留下（E06-D032）。歷史補正欄位留下（E06-D030）。>> proto 區塊開頭的 `// file:` 是它在 `contract/proto/` 下的路徑。區塊以 `protoc` 編譯驗證過。v0.86 依 E08-D065 改了 `md.proto` 的 `FeedEvent` 與 `read.proto`。v0.85 依 E06-D033 改了 `td.proto` 的 `td.order` 與 `td.view` 區塊。v0.83 把 `OmsViewRequest.settled` 改成 `reserved 2` 與 `reserved "settled"`。v0.82 刪掉 `td.proto` 的 `reserved`，並加 `ViewReply.cancel_batch`。v0.77 改了 `mdctl.proto` 的 `AtomAssignment.record` 註解：定案時保留。v0.76 刪掉 `mdctl.proto`、`md.proto` 的 `reserved`。v0.74 改了 `mdctl.proto` 的 `tape_budget_bytes` 註解。v0.73 改了 subject 註解（`state.proto` 的 `EntryStatus.subject`、`stsctl.proto` 的 `subject_prefix`、`read.proto` 的 view／fetch 標題與 `FetchKlines.ticker`、`sym.proto` 的 `RevisionsRequest` 與 `Changed`）。#194 已把 `contract/proto/` 對齊這幾行；其餘仍逐字相同（第一行除外）。v1.91 在 §3.6 的 `SessionSpec` 加上 `event_log`（欄位 17）與 `EventLog`，在 §6.1 的 `InitPayload` 加上 `event_log`（欄位 12）、`Report` 加上 `event_log`（欄位 6）與 `EventLogStat`，與 `contract/proto/` 相同（E20-D007）。v1.83 把 §3.6 的 `AgentRecord.log_addr` 與 `contract/proto/` 對齊，並加入 `log.proto`（E14-D002、E14-D003）。v1.81 在 §3.6 的 `AgentRecord` 加上 `log_addr`（欄位 8，E14-D002）；當時 `contract/proto/` 還沒有這一欄。
## 0. 總覽

```
  API server ──寫宣告──▶ etcd（控制面，每個 region 一個）◀──watch／寫──▶ controller
                              ▲ watch 需求與指派；寫 ack、狀態
               ┌──────────────┼──────────────┐
           STS agent       MD agent       TD agent
               │ C3            │ C3            │ C3
             shim            shim            shim
               │ C4            │ C4            │ C4
        session worker ◀── C6（NATS）──▶ conn worker、account worker
```

控制流只走垂直方向：API server 寫宣告，controller 推導需求與指派，agent 照著起停 worker（DECISIONS E09-D001、E09-D007）。agent 之間沒有控制流，平面之間只有 C6 的資料流。

session log 不走上面的 NATS。API server 用 HTTP 連 STS agent 的 `AgentRecord.log_addr`（契約 L，§11，E14-D010）。

策略事件紀錄也不在上面的契約裡。開啟時，Go SDK 把交給策略的輸入與策略的輸出寫成 session volume 裡的檔案，離線的 `dump` 與 `sdk.Replay` 讀它，不經 NATS、shim 或 `ctx.Log()`（§12，E20-D006、E20-D010）。

| 契約 | 兩端 | 傳輸 | 內容 | 擁有者 |
|---|---|---|---|---|
| E | API server、controller、agent ⇄ etcd | etcd key ＋ watch | 宣告、需求項目、STS 的指派、ack／nack、agent 狀態（`mftiko.state.v1`；session 的宣告在 `mftiko.session.v1`） | 依前綴，見 §3.1 |
| C3 | agent ⇄ shim | unix socket | attach、生命週期、事件、信號（`mftiko.shim.v1`） | 平台 |
| C4 | shim ⇄ worker | socketpair（worker 的 fd 3） | 生命週期、心跳、回報、結束方式（`mftiko.worker.v1`） | 平台 |
| C5 | agent ⇄ worker（包在 C3、C4 裡） | — | 各平面的 payload（`stsctl`、`mdctl`、`tdctl`） | 各平面 |
| C6 | worker ⇄ worker、服務 | NATS | 行情、行情讀取、下單、帳號事件、商品資料（`mftiko.md.v1`、`mftiko.td.v1`、`mftiko.sym.v1`） | `md.v1` MD、`td.v1` TD、`sym.v1` SYM |
| A | console、CLI ⇄ API server | HTTPS（JSON；串流是 SSE） | 策略目錄、session、帳號、各平面與 controller 的狀態、認證（`contract/openapi/api/v1.yaml`，DECISIONS E10-D002） | API server |
| L | API server ⇄ STS agent | HTTP（一期不開 TLS） | session worker 的 stdout、stderr（`mftiko.log.v1`，varint 長度前綴的 `Frame`） | STS agent |
| S | 外部服務 ⇄ SYM | gRPC（HTTP/2，預設 h2c） | 商品資料的查詢與變更串流（`mftiko.sym.v1.SymService`，與 C6 的 `sym` 同一組訊息，§7.3，DECISIONS E22-D001） | SYM |

每份契約目前的狀態與定案的時點見 §1。

API server（`cmd/mftiko-api`）的設定分三類。`-in` 讀 `mftiko-etcd-roles` 同一份部署 JSON（E10-D012、E13-D012）。`-config` 讀 API 專用 JSON：使用者 `name` 與 token SHA-256（E10-D009）、allow 清單（E10-D119，修改 E10-D013；策略與 inputs 的 repository 都比對，E15-D007）、每個 input 的大小上限 `max_input_bytes`（E15-D006，省略或 0 是 1 GiB）、Docker config.json 路徑（`registry_creds`，空則匿名）與 `plain_http_hosts`（E10-D122–E10-D124）、副本刪除寬限 `td_replica_grace`（E21-D050、E21-D058，省略或 0 是 10 秒，須 ≥ TD agent 的 `-linger`；短於 TD 預設 linger 5 秒時啟動記 warn 並照常啟動，API 讀不到 agent 實際的 `-linger`）、W5 保留期（E10-D017，預設 7 天）、region 不可用門檻（E10-D014，預設 15 秒）、監聽位址。秘密值走環境變數，比照 controller：etcd `api` 密碼、cookie HMAC 金鑰、Postgres DSN（DECISIONS E10-D023）。session log 的 bearer 是另一份（E14-D001）：API 的設定存 token，STS agent 只存 SHA-256。位址與編碼見 §11。Load 讀進並驗證全部設定，不在 Load 時連 Postgres 或 registry。API 啟動時建立 Postgres 連線池，但不等它連上；readiness 仍只看 etcd（E10-D048，修改 E10-D024）。Postgres 不可用時稽核寫不進去，建立 session 回 503 且不寫 etcd（E10-D031）。`allow` 每一項是 host，或 host 加路徑前綴，單獨的 `*` 表示任何 host 上的任何路徑（E10-D119、E10-D122）。請求的 `repository` 是完整路徑；寫進 spec 與回應的 `repository` 都是這條完整路徑，`id` 是該路徑的最後一段、只供顯示（E10-D118、E10-D122）。列出一個 repository 的 tag 才連 registry，而且不快取（E10-D057、E10-D060、E10-D121）。W5 在既有的 reconcile 裡刪除過保留期的 terminal session：先關閉 `session_records`，再以 `deleteIf` 刪 etcd；Postgres 不可用則該輪不刪（E10-D080–E10-D083）。`DELETE /api/v1/sessions/{session_id}` 立即刪除 terminal session，非 terminal 回 409 `not_terminal`，成功與重複刪除回 204，Postgres 不可用回 503 `storage_unavailable`（E10-D084）。除了 `POST /api/v1/auth/login`，每個 `/api` 請求都要認證（E10-D009）。CLI 送 `Authorization: Bearer <token>`。console 用該 token 換 cookie，名稱 `mftiko_session`，`HttpOnly`、`Secure`（明文 HTTP 也一樣，E10-D050）、`SameSite=Strict`、`Path=/`。cookie 值是 `base64url(JSON)` + `.` + `base64url(HMAC-SHA256)`，沒有 padding；JSON 是緊湊的 `{"name":"<name>","exp":<unix 秒>}`，金鑰順序與這兩個欄位固定，HMAC 蓋這段 JSON 的原始位元組，金鑰是各副本共用的 cookie HMAC 字串的原始位元組，預設 12 小時。空的 Bearer 也算帶了且無效。Bearer 與 cookie 同時存在時看 Bearer；Bearer 無效回 401，不退回 cookie（E10-D051）。`Authorization` 不是 Bearer 時才看 cookie。登出只清 cookie，沒有拒絕清單，客戶端留著的舊值在 `exp` 之前仍然有效。以 cookie 認證的寫入（沒有 body 的也算）與登入要求 `Content-Type: application/json`，Bearer 不檢查（E10-D110）。稽核在回應之後把一列放進有上限的佇列，由背景寫入，不拖慢回應；佇列滿了丟棄，記 error log 與計數器；SIGTERM 在 E10-D027 的收尾時限內把佇列寫完（E10-D049）。`/healthz`、`/readyz` 與 `/metrics` 不記，靜態檔也不記。body 存 jsonb，上限 64 KiB，超過就截斷並標記成 `{"truncated":true,"len":<redacted bytes>,"prefix":"<head>"}`；不是 JSON 只記長度；帳號憑證欄位與 `token` 欄位先移除（E10-D010、E10-D052）。`X-Request-Id` 一律由伺服器產生並回給呼叫端，不採用外面帶進來的（E10-D053）。來源只記 `RemoteAddr`（含 port），不信任 `X-Forwarded-For`（E10-D054）。登入不限速。token 須是至少 32 bytes 的隨機值，產生方式是 `token=$(openssl rand -base64 32 | tr -d '\n'); printf '%s' "$token" | sha256sum`，把 hex 放進 `users[].token_sha256`，呼叫端送 token 字串本身；設定只存 SHA-256，API 無法檢查長度（E10-D055）。每個 cluster 一個 `Mirror`，監看整個 `/mftiko/v1/` keyspace（`api` 角色可讀全部），不拆前綴（E10-D025）。任一 region 可用，`/readyz` 回 200，body 列出每個 region 的狀態與 `unavailable_regions`；全部不可用才回 503。`/healthz` 只看進程存活（E10-D026）。`GET` 與 `HEAD /metrics` 是 Prometheus 文字，不認證、不記稽核、不在 OpenAPI，比靜態檔先對上（E12-D038）。內容是這個行程自己的 gauge：`mftiko_agent_up`（instance、plane、region）、`mftiko_controller_leader`（instance、region）、`mftiko_worker_phase`（instance、phase、plane、region）、`mftiko_worker_bus_up`（instance、plane、region、worker）、`mftiko_region_available`（region）、`mftiko_postgres_up`、`mftiko_registry_up`、`mftiko_artifact_pull_failing`（instance、region、digest）、`mftiko_artifact_pull_fail_since_seconds`（同一組標籤），以及 counter `mftiko_td_pubkey_changed_total`（`td_instance`；這個行程採用了新的 TD 公鑰指紋才有樣本，E21-D038）。agent、controller、worker 系列等該 region 第一次同步之後才輸出；之後 `AgentRecord` 的 key 在就是 1，後來 region 過期也維持 1。六個已知 phase（`STARTING`、`RUNNING`、`STOPPING`、`BACKOFF`、`EXITED`、`LOST`）連 0 都輸出，另外的非空 phase 也輸出。`BACKOFF` 對應需求 `PENDING`，政策放棄後的 `EXITED` 對應 `DEAD`，`LOST` 維持最後一次的項目狀態。行程內的 websocket 重連不改 `WorkerStatus` 的 phase。md conn worker 的 NATS 斷線寫進 `conditions`（type `bus_disconnected`），不改 phase，也不改 `EntryStatus`（E12-D063）。重連 handler 一觸發 `mftiko_worker_bus_up` 就回到 1，不等緩衝排空（E12-D065）。`mftiko_region_available` 與 `/readyz` 同一個比較，含尚未第一次同步的 0。Postgres 是刮取當下對既有連線池 `Ping`，沒有池是 0。`mftiko_registry_up` 沒有單一 registry 位址可探，維持 0（E10-D122、E12-D038）。`mftiko_artifact_pull_failing` 只看 STS 的非 terminal session：策略與 input 的 digest 沒有 `artifact_pull` condition 是 0，有則是 1；`mftiko_artifact_pull_fail_since_seconds` 是該 digest 最早一筆的首次失敗時間（unix 秒），只在 1 的時候輸出。門檻不在 mftiko，範例 `for: 5m`。MD、TD 的 artifact 不在這兩個 gauge（E12-D069、E12-D070）。磁碟、CPU、記憶體不在這裡。不打 webhook、不設門檻。API 不連 NATS，也不探測交易所；bus 這個 gauge 讀的是 etcd 裡的 condition。readiness 仍不看 Postgres（E10-D048）。SIGTERM 後 readiness 先轉 503、停止接新請求、等進行中請求，最多 10 秒（可設定），以 0 結束（E10-D027）。`-web` 指向 `web/build`，從磁碟讀、不嵌入 binary；非 `/api/` 且找不到檔案的路徑回 `index.html`；未設 `-web` 只提供 API（E10-D028）。有 `-tls-cert`、`-tls-key` 跑 HTTPS 加 HTTP/2（SSE 需要，E10-D005）；沒有則明文 HTTP，只給 dev。監聽預設 `:8080`，與 `make web-dev` 的 proxy 一致（E10-D029）。
console（`web/`）呼叫 API 用 E10-04 產的 openapi-fetch client（`web/src/lib/api.ts`，型別在 `web/src/lib/gen/api/v1.ts`）。樣式是 Svelte 元件的 scoped CSS，加上一份全域 CSS 變數，沒有 UI 框架（E10-D074）。即時更新用瀏覽器原生 `EventSource` 連 `GET /api/v1/events`：cookie 自動帶上，斷線由瀏覽器重連並送 `Last-Event-ID`，收到 `reset` 就重新 list（E10-D075、E10-D005）。每一頁的 `/events` 至多一條，只訂該頁需要的 topic；log 追蹤另外一條（E10-D107，E14-D036 修改）。任何 API 回 401，console 導向 `/login`，登入成功後回到原來的頁；登入頁只有 token 欄位，token 不寫入 localStorage，認證只靠 cookie（E10-D076、E10-D009）。跨頁狀態是 Svelte 5 runes 的一個全域 store，只放登入使用者、region 可用性、`controller_absent`（E10-D077、E10-D014）。`vite dev` 把 `/api` proxy 到 `localhost:8080`，瀏覽器眼中 cookie 同源，與正式環境由 API 同源提供 console 一致（E10-D078、E10-D009、E10-D028）。CI 跑 `svelte-check` 與 console 的 build；不在這裡跑 vitest 或 Playwright，端到端驗收是 #324（E10-D079）。

策略頁輸入完整 repository，列出該 repository 的 tag 與完整 digest，並標出回應的 `latest`（E10-D121）。沒有全域目錄，也沒有 manifest 頁。建立 session 在 `/sessions/new`。必填 `name` 與 `sts_instance`（E10-D032：使用者指定，且必須是 topology 裡的 STS）。再填完整 repository，向 `GET /strategies?repository=` 載入 tag，再選 `ref`。params 是 JSON 文字框：console 只檢查是合法 JSON，原樣送出，不把文字解析成 JS 值再序列化（E10-D033、E10-D086）；空白省略。建立時 API 才讀 manifest 並檢查 kind（E10-D120）。manifest 的預設 params 沒有進列表回應，所以文字框是空的（E10-D086、§8.2）。feeds 是可增刪的列，`feed` 與 `md_instance` 自由輸入，console 不比對清單，由 API 驗證（E10-D087）。帳號從 `GET /accounts` 下拉，`td_instance` 從 TD instance 清單選擇，必填（E21-D005）。algo_id 由使用者在本 session 自行宣告（1–1023，可增刪），換帳號就清空。帳號不存 `algo_ids`，不新增每帳號的 algo 清單（E10-D088、E06-D002、E10-D012）。重啟模式省略則是 `on_failure`；`max_restarts` 或 `window_s` 為 0 時取部署預設 5 次、300 秒（E09-D019）。逾時與限制的空欄省略，0 用平台預設：`deps_timeout_s` 60 秒（E13-D002），`start_timeout_s` 60 秒、`grace_ms` 10 秒、`recv_window_ms`、`hook_timeout_s`、`volume_mb` 取 STS 的部署設定（E09-D018、E08-D003）。每次打開精靈產生一個 UUID 當 `Idempotency-Key`，送出失敗重試沿用同一個（E10-D089、E10-D068）。API 錯誤的 JSON Pointer 對到欄位；對不到的放表單頂端（E10-D090）。`/sessions` 列現存 session 的狀態、策略、帳號、建立者、時間，SSE 即時更新；`/session-records` 歷史不在本票。建立成功後導向該 session 的詳細頁（E10-D091）。

帳號頁 `/accounts` 列出現有帳號的種類、`exchange`、`exch_account_uid`、`referenced_by`，並顯示 `deleted_at`。帳號沒有 `td_instance` 與 `region`（E21-D052、E21-D054）。`referenced_by` 的 session 連到 `/sessions/{id}`，`api_id` 連到 `/accounts/{api_id}`（E10-D103）。建立在 `/accounts/new`，`exch_account_uid` 必填。種類選單來自 `GET /account-kinds`，順序與 API 相同。`supported` 為 false 的項目不可選、顯示為灰色，原因寫在項目上：`kind_unsupported`，並附上 `trades`。`supported` 為 false 是因為該種類交易的 venue 不是恰好一個（E06-D014、E10-D011、E10-D098）。建立帳號不填 TD instance（E21-D052）。選了種類之後，表單只列出該種類的 `key_types`；`passphrase` 為 true 才出現 passphrase。更新在 `/accounts/{api_id}`：`kind` 只顯示、不能改。憑證區預設收起，勾「更換憑證」才展開；不勾則請求不帶 `credentials`，沿用原密文（E10-D100、E10-D062）。key type 為 `ed25519` 時，secret 是多行文字框，換行原樣保留，並可選一個 `.pem` 檔把檔案文字讀進這個框；自動填入與拼字檢查關閉。送出的 `credentials.secret` 是框裡的原樣文字，含換行，不另做轉換。HMAC 的 key、secret、passphrase 是 `type=password`；key 在兩種 key type 都是 password。送出當下把 key、secret、passphrase 從頁面狀態清掉，不寫入 localStorage、sessionStorage 或其他儲存；進行中的 `.pem` 讀入若在清除之後才完成就丟棄。成功或失敗的畫面都不回顯密鑰（E10-D101）。建立成功後導向該帳號頁。刪除先確認。409 `referenced` 重新讀取帳號並列出 `referenced_by` 的 session。409 `conflict` 重新載入帳號後再確認一次，不自動刪（E10-D102）。欄位錯誤的 JSON Pointer 對到欄位，對不到的放表單頂端（E10-D090）。


Session 詳細頁 `/sessions/{id}` 顯示 phase、incarnation、`end_reason`、狀態原因，以及各需求項目的種類、對象、provider、狀態與原因（`REJECTED` 的原因在這一欄，未知 ticker 因此看得到）。log 顯示 `LogLocation` 的主機、stdout 與 stderr 的完整路徑，各附複製按鈕。STS instance 的 `AgentRecord.last_known` 為真時，log 加註最後已知（E10-D105、E10-D096）。同一區塊有 stdout、stderr 分頁：前端依事件的 `stream` 分開放，切換分頁不重連，請求不加 stream 參數（E14-D037、E14-D011）。最後幾行的預設是 200，可選 100、500、1000，請求帶 `tail`（E14-D038）。追蹤關著時不開 `EventSource`：以 `tail`、不帶 `follow` 讀一次，收到 `end` 就停。追蹤打開時另開一條 `EventSource` 連 `GET /sessions/{id}/logs`，query 是 `tail` 與 `follow=true`，關掉開關或離開頁面即關閉（E14-D036）。每個分頁在瀏覽器最多留 5000 行，超過丟最舊的。`gap` 在該分頁顯示 `some output was rotated out`。`EventSource` 被關閉（例如 503 `logs_unavailable`），或這次讀取失敗、或在 `end` 之前結束，顯示「目前讀不到 log」與重試按鈕，不自動反覆重連；追蹤中的網路斷線由瀏覽器帶 `Last-Event-ID` 重連（E14-D039）。收到 `end` 顯示原因（`terminal` 已結束、`removed` 已刪除、`eof` 已讀到結尾）並關閉連線（E14-D040）。下載是連 `GET /sessions/{id}/logs/export` 的一般連結，中斷由瀏覽器顯示。不做搜尋，不解析 ANSI。`state_out` 只顯示 digest，附複製，不顯示其他欄位，也不提供下載（E10-D106）。結束按鈕先確認。`spec.desired_state` 已是 `ended`，或 phase 是 `done`、`failed`（terminal，W5）時不顯示按鈕。確認後呼叫 `POST /sessions/{id}/end`（E10-D104）。這一頁的 `/events` 一條：`sessions` 帶上 `session_id`，以及 `instances`（最後已知值在 STS 的 `AgentRecord` 上，不在 `LogLocation`）。log 追蹤不在這條連線上（E14-D036）。收到 `reset` 重新讀這筆 session。

Agents 頁 `/agents` 依平面 `sts`、`md`、`td` 分組。每組列出 instance 的 `AgentRecord` 與 worker；`last_known` 的紀錄加標記。controller 另列 `ControllerStatus` 的 `AgentRecord`（這份回應沒有 worker）。`controller_absent` 與 `unavailable_regions` 用版面上方既有的橫幅（E10-D108、E10-D077）。這一頁一條 EventSource，只訂 `instances`。收到 `reset` 重新 list。worker 來自 `GET /instances/{name}`，列表本身沒有 worker。

Market 頁 `/market` 唯讀列出 MD instance，以及各 instance 上 kind 為 `feed` 的需求狀態與原因。沒有搜尋、沒有篩選、沒有寫入（E10-D109）。feed 狀態同樣來自 `GET /instances/{name}`。這一頁一條 EventSource，只訂 `instances`。收到 `reset` 重新 list。

總覽同時要 session 與 instance，所以一條 EventSource 訂這兩個 topic。Session 列表只訂 `sessions`。沒有這些資料的頁不開 `/events`（E10-D107）。log 追蹤不在這條連線上（E14-D036）。收到 `reset` 由 `web/src/lib/live.svelte.ts` 重新 list。

`cmd/mftiko` 只對 API 說話，用 `contract/gen/api/v1` 的 Go client（E11-D001、E10-D003）。`mftiko-pack` 與 `mftiko-seal` 維持獨立工具。命令列是標準庫 `flag`，分派 `mftiko <資源> <動作>`，另有單字命令 `login`、`whoami`、`help`；不加 cobra，一期不做 shell 補全（E11-D002）。設定檔是 `~/.config/mftiko/config.yaml`，可以有多組具名 context。`--context` 與 `MFTIKO_CONTEXT` 選擇；兩個都設時必須相同，都沒設就拒絕，不挑預設 context。檔案權限寬於 0600 就拒絕讀取。token 來自 `MFTIKO_TOKEN` 或該 context，環境變數優先。`login` 例外：token 只從 stdin 讀，`GET /auth/me` 成功才寫進所選 context，失敗不改檔。token 不是旗標，也不出現在輸出與錯誤訊息。`whoami` 只呼叫 `GET /auth/me`。認證只用 `Authorization: Bearer`，不使用 cookie，也不呼叫 `POST /auth/login`（E11-D003、E11-D004、E11-D006）。context 的 `url` 是這個 client 的 server，路徑是 `/api/v1`。TLS 預設驗證；`ca_file` 的 PEM 是唯一信任根，仍檢查主機名。明文 HTTP 要在該 context 設 `insecure_http: true`，否則拒絕（E11-D005）。成功 exit 0，用法與設定錯誤 exit 1，網路錯誤 exit 2。API problem 的 `code` 對到固定 exit code：`validation_failed` 10、`unauthenticated` 11、`not_found` 12、`conflict` 13、`not_terminal` 14、`referenced` 15、`algo_overlap` 16、`region_unavailable` 17、`storage_unavailable` 18、`registry_unavailable` 19、`internal` 20、`invalid_artifact` 21、`logs_unavailable` 22（E14-D008）、`td_pubkey_unavailable` 23（E21-D039）。錯誤輸出同一行寫名稱與號碼，接著 `detail`、每條 `errors[].path`，以及回應的 `X-Request-Id`。exit code 看 body 的 `code`，不看 HTTP status（E11-D007、E11-D008）。預設是表格，時間用本地時區；`-o json` 原樣寫出 API 的 JSON。HTTP 逾時預設 30 秒，`--timeout` 可改。`User-Agent` 是 `mftiko-cli/<版本>`。沒有 body 的請求不補 `Content-Type`（E10-D110）。刪除類命令在 TTY 上詢問，提示 `[y/N]`，只接受 `y` 或 `Y`；`--yes` 在 TTY 上不跳過詢問。非 TTY 沒有 `--yes` 就拒絕（exit 1），不讀 stdin。確認函式給 E11-04、E11-06 用（E11-D009）。唯讀查詢是 `mftiko strategy list <repository>`、`mftiko instance list`、`mftiko instance show <name>`、`mftiko instance retire <name>`、`mftiko account-kind list`（E11-D010–E11-D013）。strategy list 預設自動翻完全部頁，每一頁請求的 limit 是 1000；`--limit N` 限制總筆數；`--cursor` 只取那一頁。自動翻頁的 `-o json` 合併成單一 `{"items":[...]}`，`unavailable_regions` 取各頁聯集，不帶 `next_cursor`；指定 `--cursor` 時照 E11-D008 原樣輸出該頁。有 `unavailable_regions` 或 `controller_absent` 時 stderr 警告一次，並列出缺少的 region，exit code 不變。單一資源 503 是 `region_unavailable`（exit 17）。`registry_unavailable`（exit 19）的訊息明寫為 registry 連線問題。strategy list 印每個 tag 與完整 digest，digest 等於回應 `latest` 的列標 `latest`（該 tag 不在這一頁也標）。自動翻頁的 `-o json` 另保留 `repository` 與 `latest`（E10-D121）。session show 的短 digest 仍是前 7 碼（不含 `sha256:` 前綴）。instance 的表格含平面、agent 是否在、以及 `last_known`。account-kind 的表格含 `trades`、`key_types`、`passphrase`、`supported`。

`mftiko account list`、`show <api_id>`、`create`、`update <api_id>`、`delete <api_id>` 管理交易帳號（E11-D014–E11-D018）。憑證只從 `-key-file`、`-secret-file`、`-passphrase-file` 讀，旗標值是路徑；`-` 表示 stdin，最多一個。TTY 上沒給的必要檔案改為不回顯的互動輸入：HMAC 的 key、secret、passphrase 各讀一行，ed25519 的 secret 讀到 EOF。ed25519 的 secret 原樣送出（含換行）；HMAC 的值只去掉結尾一個換行，CR LF 算一個。`key_types` 只有一種時用那一種；多於一種時 `-key-type` 必須是其中之一，這個值不是憑證。送出前讀 `/account-kinds`。`supported` 為 false，或種類不在清單裡，client 不送出，exit 10，訊息與 API 的 400 相同（`/kind` 的 reason 是 `is not accepted`）。必要欄位依 `key_types` 與 `passphrase`：passphrase 為 true 則必填，為 false 則不能帶，key 與 secret 不可為空。`account create` 的 `-name`、`-kind`、`-exch-account-uid` 必填。`-td-instance` 不再接受（E21-D052）。`-exch-account-uid` 是交易所帳戶識別，CLI 去掉前後空白後送出（E21-D025）。`account list` 與 `account show` 接受 `-include-deleted true`，送出 `include_deleted=true`（E21-D012）。`account list` 也不再接受 `-td-instance`。`account update` 先讀 `revision`，再以 body 的 `revision` CAS。給了任一憑證檔就換成完整的一組；一組都沒給就不送 `credentials`，沿用原密文（E10-D062）。單獨的 `-key-type` 是用法錯誤。`create` 與 `update` 的 `-worker REPOSITORY:TAG`（或 `@DIGEST`）與 `-worker-params FILE` 宣告自己的 TD 實作，`update -worker none` 送 `null`，改回內建（E24-D023，草案）。清單裡沒有的種類要加 `-exchange` 才送得出去，這時 `-key-type` 必填（E24-D024，草案）。409 `conflict` 不自動重試，exit 13，stderr 提示重新執行。`account delete` 帶讀到的 `revision`，確認用 E11-D009；409 `referenced` 列出 `referenced_by` 的 session，exit 15。stdout、stderr、錯誤與 `-v` 的 `X-Request-Id` 都不含憑證。`account list` 沿用 E11-D010–E11-D012：預設每頁 `limit=1000` 並翻到沒有 `next_cursor`；`-limit N` 限制總筆數；`-cursor` 只取該頁，`-o json` 原樣寫出。自動翻頁的 `-o json` 合併成單一物件，`items` 串接，`freshness.unavailable_regions` 是各頁聯集，`freshness.controller_absent` 是各頁的或，不帶 `next_cursor`。有 `unavailable_regions` 或 `controller_absent` 時 stderr 只警告一次（`mftiko: warning: unavailable regions: <名，排序後以逗號空格隔開>`、`mftiko: warning: controller absent`），exit code 不變。

`mftiko session create -f <file>` 從一份 session 檔建立 session（E11-D019–E11-D023）。檔案與 `SessionCreate` 一對一（snake_case）。YAML 與 JSON 都接受，`-f -` 讀 stdin，三者走同一個 `gopkg.in/yaml.v3` 節點解析器；JSON 視為 YAML 子集。所有數字保留原文、不經 float。重複 key 報錯。會產生非法 JSON 或語意不清的數字（`0755` 這類前導零、`0x1F`、`0o17`、`.inf`、`.nan`）報錯並指出行號，要求加引號，不猜成八進位或十六進位。布林照 YAML 1.2：只有 `true`／`false` 是布林（YAML 1.2 的 `true`、`True`、`TRUE`、`false`、`False`、`FALSE`），`no`、`on`、`yes`、`off` 等一律為字串，不警告。client 只確認檔案能成為合法 JSON，不重複 API 的驗證（E10-D012）。每次執行產生一個 UUID 當 `Idempotency-Key`，`-idempotency-key` 可指定。只在連線失敗或逾時時重試，最多 3 次，間隔 1 秒、2 秒、4 秒，沿用同一個 key 與同一份 body。同 key、不同 body 的 409 `conflict` 說明「此 key 已用於不同內容」並印出 key。錯誤輸出一律附上這個 key。API 的 JSON Pointer 依節點位置對回檔案，印 `檔名:行:欄 路徑 訊息`；對不到時只印路徑。建立成功印 `session_id` 與 API 解析到的策略 digest。`-o json` 原樣寫出 API 的 JSON。

`mftiko session list`、`show <id>`、`end <id>`、`delete <id>`，以及 `mftiko record list`、`show <record_id>`，讀取與操作 session（E11-D024–E11-D028）。`session list` 呼叫 `GET /sessions`。篩選旗標是 `-phase`（可重複）、`-active`（`true` 或 `false`）、`-sts-instance`。分頁沿用 E11-D010–E11-D012：預設每頁 `limit=1000` 並翻到沒有 `next_cursor`；`-limit N` 限制總筆數；`-cursor` 只取該頁，`-o json` 原樣寫出。自動翻頁的 `-o json` 合併成單一 `{"items","freshness"}`，`unavailable_regions` 取各頁聯集，`controller_absent` 是各頁的或，不帶 `next_cursor`。有 `unavailable_regions` 或 `controller_absent` 時 stderr 只警告一次，exit code 不變。`session show` 呼叫 `GET /sessions/{id}`。表格依序是 spec 摘要、狀態、需求項目、dependency Condition、結束資訊、log 位置。spec 摘要印策略的 `id`（回應有才印）、名稱、digest 前 7 碼（不含 `sha256:` 前綴）、STS instance、`created_at`（本地時間，E11-D008）、`created_by`。不反查 registry。`-o json` 保留完整 digest。狀態印 `phase`、`reason`、重啟次數。需求項目每項印 ack 狀態；`rejected`、`dead` 標成 `REJECTED`、`DEAD` 並附原因；`silent` 照 E10-D036 顯示。結束資訊印 `outcome`、exit code、signal。log 位置印 `<sts_instance> <host>:<完整路徑>`（stdout 與 stderr 各一），並印 `LogLocation` 的主機。STS instance 的 `AgentRecord.last_known` 為真時註明「最後已知，agent 目前不在線」。讀內容是 `mftiko session logs` 與 `session export-logs`（E14-D006）。`--tail` 預設全部。`--latest` 是最新建立的 session。匯出是 tar.gz，`manifest.json` 在最後（E14-D005）。`logs_unavailable` 是 exit 22（E14-D008）。一期不做 `-t`、`--since`、`--until`（E14-D004）。`-o json` 原樣寫出 session 的 body，不另外讀 instance。`session end` 呼叫 `POST /sessions/{id}/end`，確認用 E11-D009：TTY 詢問 y/N，非 TTY 須 `-yes`；已結束的照樣成功。`session delete` 呼叫 `DELETE /sessions/{id}`，確認同樣用 E11-D009；非 terminal 回 `not_terminal` 時 exit 14，並提示先執行 `session end`。`record list` 呼叫 `GET /session-records`，篩選是 `-session-id`、`-strategy-id`、`-created-by`、`-api-id`、`-created-after`、`-created-before`。`-api-id` 只留 spec 引用了這個帳號的紀錄，含 spec 已刪的 session（E21-D072）。時間接受 RFC 3339，或 `YYYY-MM-DD`（本地時區午夜），不收相對時間。分頁照 E11-D010；自動翻頁的 `-o json` 合併成 `{"items":[...]}`，不帶 `next_cursor`。`record show` 呼叫 `GET /session-records/{record_id}`。spec 在 session 刪除之後仍印得出來（E10-D097）。

`mftiko session logs <id>` 與 `mftiko session export-logs <id>` 讀 session worker 的 stdout 與 stderr（E14-D031–E14-D035）。兩者都接受 `--latest`，與 session id 互斥。`--latest` 呼叫 `GET /sessions`，每頁 `limit=1000` 並翻完 `next_cursor`，不帶 phase、active、sts 篩選，由 CLI 比較 `created_at`。沒有 `created_at` 的列比任何有時間的列舊。時間相同時 session id 較大的勝出。一筆都沒有是 `not_found`（exit 12）。清單有 `unavailable_regions` 或 `controller_absent` 時 stderr 警告一次，仍從回傳的列裡挑。

`session logs` 呼叫 `GET /sessions/{id}/logs`。worker 的 stdout 寫到 stdout，stderr 寫到 stderr。`--stream stdout` 或 `--stream stderr` 只輸出那一邊；另一邊仍會送來，只是 CLI 不印（E14-D032）。沒有 API 的 stream 參數。`gap` 在 stderr 印一行 `mftiko: some output was rotated out`，被濾掉的 stream 不印。`-f` 與 `--follow` 是布林，只在這個命令把 `follow=true` 送出；`session create -f` 仍是檔案路徑。`--tail N` 含 0 照送；省略則不送 `tail`。這條連線的 HTTP client 不設 `Timeout`，重連、退避、45 秒無位元組與 `Last-Event-ID` 沿用 E11-D029、E11-D030：第一次失敗等 1 秒，之後加倍，上限 30 秒；收到任何位元組就把下一次退避放回 1 秒。有沒有 `-f` 都一樣：body 在 `end` 之前結束或連線中斷就帶 `Last-Event-ID` 重連。退避已經到 30 秒之後又失敗，exit 2，訊息是 `network (2): reconnect exhausted`。命令的 context 取消則 exit 0。problem 回應不重試，含 503 `logs_unavailable`（exit 22）與 `region_unavailable`（exit 17）。`end` 的 `eof`、`terminal`、`removed` 都 exit 0。輸出經 redact，不含 token（E11-D003）。`-o` 不適用。HTTP 404 且 body 不是帶 `code` 的 problem（舊 API 沒有這條路徑）印 `API 版本太舊`，exit 1。problem 的 `not_found` 仍是 exit 12。

`session export-logs` 呼叫 `GET /sessions/{id}/logs/export`。預設檔名是 `mftiko-<session_id>-logs-<UTC 時間>.tar.gz`，時間格式 `20060102T150405Z`，寫在目前目錄。`-o` 與 `-output` 是檔案路徑，不是 `json`。路徑已存在（含目錄）不覆蓋，exit 1，而且不送這個請求。先在同一目錄寫暫存檔（模式 0600），gzip 與 tar 都讀完、而且有一個名為 `manifest.json` 的一般檔，才用硬連結放到目標並刪掉暫存。gzip 或 tar 中途截斷，或沒有 `manifest.json`，刪掉暫存，exit 2。不解析 manifest，也不比對 sha256（E14-D034）。這次下載使用有 `--timeout` 的 HTTP client。不重連。`logs_unavailable` 是 exit 22。舊 API 的純 404 同樣印 `API 版本太舊`，exit 1。

`mftiko session watch [id]` 看 session 的即時變化（E11-D029–E11-D034）。連線是 `GET /api/v1/events?topics=sessions`，帶 id 時加上 `session_id`（E10-D038）。SSE client 自寫，用標準庫逐行解析 `event`、`id`、`data`，不加套件（E11-D029）。認證只用 `Authorization: Bearer`，不送 cookie，也不補 `Content-Type`（E11-D004、E10-D110）。這條連線的 HTTP client 不設 `Timeout`：`--timeout`（預設 30 秒）會把還在收心跳的 watch 切斷。`--timeout` 仍管建立、結束，以及 `reset` 之後的 list 與 GET。重連是指數退避，第一次失敗等 1 秒，之後加倍，上限 30 秒，並帶最後一個 `id` 欄位當 `Last-Event-ID`；空的 `id` 欄清掉它，沒有 `id` 行則保留，空的不送這個標頭。第一次連線不等待。收到任何位元組（含以 `:` 開頭的心跳註解）就把下一次退避放回 1 秒。45 秒（3 次 15 秒心跳，E10-D005）沒有任何位元組，包含還在等回應標頭，視為斷線並重連（E11-D030）。送出緩衝滿了被伺服器斷線，同樣帶 `Last-Event-ID` 續接（E10-D095）。`watch` 一直重試，直到這個命令的 context 取消，exit 0。`--wait` 只重試到 `--wait-timeout`，預設 10 分鐘；睡眠不會超過剩下的時間。到了就 exit 38，名稱是「等待逾時」。4xx 的 problem 不重試，exit code 沿用 E11-D007。5xx 重試。503 `region_unavailable` 不回 exit 17。

不帶 id、stdout 是 TTY、而且不是 `-o json` 時，整表重畫（E11-D031）。列依 session id 排序。前一幀有內容時先回到那一幀的起點並清掉，再寫新的一幀。`-o json` 或 stdout 不是 TTY 時，每個事件一行 JSON：`{"event":"<名>","id":"<id>","data":<JSON>}`。`id` 只在這則事件帶了 `id` 欄位時出現。`data` 是把事件的 `data` 壓成一段 JSON；不是 JSON 就編成 JSON 字串。帶 id 時重畫 `session show` 的畫面。`Logs` 有值才讀 `GET /instances/{sts}`，用來決定要不要加「最後已知，agent 目前不在線」；這次 GET 失敗就不加那一行，其餘照畫。收到自己的 `session_removed` 時，stdout 印 `mftiko: session <id> removed`，exit 0，不另寫 JSON。不帶 id 的 `session_removed` 只從表拿掉該列，或在 NDJSON 多一行，不結束命令。`watch` 只訂 `sessions`，不訂 `instances`。`--wait` 不重畫，也不寫 NDJSON。

`session create --wait <phase|terminal>` 在印出建立結果（含 `session_id`）之後，等到那個 phase，或字面 `terminal`（E11-D032）。`session end --wait` 先照 E11-D009 確認，送出 `POST /sessions/{id}/end`，印出該次回應，然後等到 terminal。exit code 不看 POST 的 body。下一個參數只有是 phase（`pending`、`waiting`、`starting`、`running`、`stopping`、`restarting`、`done`、`failed`）或字面 `terminal` 才被吃成 `--wait` 的值；否則 `--wait` 是布林，給 `end` 用。`end --wait terminal` 可以。`end --wait` 後面若是某個 phase，是用法錯誤。`create --wait` 沒有 phase 或 `terminal` 是用法錯誤。`--wait-timeout` 沒有 `--wait` 是用法錯誤，值必須是正的 duration。`session create` 的用法錯誤與非 0 的等待都附 `Idempotency-Key`（E11-D022）。exit 0 不印這個 key。`session end` 的用法錯誤不印 key。

等待的 exit code 依 E11-D033。先符合的先用。stderr 印 `mftiko: <名稱> (<號碼>)`，號碼與名稱並列。順序是：目標是指名的 phase（不是 `terminal` 這個字）且 `status.phase` 等於它，回 0，名稱是該 phase，所以 `--wait failed` 在 phase 變成 `failed` 時回 0，即使 outcome 是 `failed`，`--wait done` 在 phase `done` 時回 0，即使 outcome 是 `failed`；phase 不是 `done` 或 `failed` 就繼續等；`end_reason` 是 `ended_by_spec` 回 0，名稱 `ended_by_spec`，這條在 outcome 的對照之前，所以 `ended_by_spec` 加上 outcome `failed` 仍是 0；`outcome` 是 `done` 回 0，名稱 `done`；然後 `failed` 30、`init_failed` 31、`crashed` 32、`hung` 33、`unknown` 34，outcome 先於其餘的 end_reason，所以 outcome `failed` 加上 `deps_failed` 是 30；然後 `deps_failed` 35、`deps_timeout` 36、`invalid_spec` 37；phase 是 `done` 且沒有 outcome、也沒有結束原因，回 0，名稱 `done`；phase 是 `failed` 而沒有對上的，或 phase 是 `done` 帶了認不出的非空 outcome，回 30，名稱 `failed`。幾個會回 0 的條件同時成立時，名稱取上面先寫到的那個：指名的 phase，然後 `ended_by_spec`，然後 `done`。字面 `terminal` 不是 phase，不因「已結束」自動回 0。未到目標 phase 就已 terminal，走同一套，不另做一張表（E11-D032）。`end_reason` 先看 `assignment.end_reason`。它是空的，而 `status.reason` 是 `ended_by_spec`、`deps_failed`、`deps_timeout`、`invalid_spec` 之一，就用 `status.reason`：terminal 之後 `SessionDemand` 可能已刪，指派不會出現在回應裡（E13-D033）。等待的 context 被取消、而且不是等到 `--wait-timeout`，回 exit 2。

收到 `reset` 時留在同一條連線，不清除 `Last-Event-ID`（`reset` 沒有 `id`），同步重新讀再繼續讀這條連線（E11-D030、E10-D094）。不帶 id 時 `GET /sessions`，每頁 `limit=1000`，跟著 `next_cursor`。帶 id，或正在 `--wait`，則 `GET /sessions/{id}`。以 session id 整份取代。NDJSON 仍印出 `reset` 那一行。list 或 GET 的網路錯誤留在這條連線上。4xx 則依 problem 結束。`watch` 的這次 list 若帶 freshness，警告沿用 E11-D012，只警告一次；`--wait` 不印這則 freshness 警告。帶 id 的 `watch` 在 reset 的 GET 得到 404 時，印 `mftiko: session <id> removed`，exit 0。`--wait` 的 404 回 39。

`--wait` 收到 `session_removed` 再 GET 這一筆，用來分開刪除與 region 不可用。region 被標成不可用時，事件也是 `session_removed`。404 回 39，名稱是「等待中 session 被刪除」。503 `region_unavailable` 則 stderr 警告並繼續重試，直到逾時（exit 38），不回 exit 17（E11-D034）。200 則照上面的 exit code 判斷。警告每個段落只印一次。知道 session 的 region（建立回應，或事件、GET 上的 `region`）時，沿用 E11-D012 的 `mftiko: warning: unavailable regions: <region>`。不知道則印 `mftiko: warning: region unavailable`。下一則 `session` 事件，或成功的 GET，清掉這個警告，region 再不可用會再印一次。`watch` 遇到 region 不可用同樣警告並一直重試。exit 38 只給 `--wait`。

`mftiko version` 與 `-version` 印兩行：`mftiko <版本> (commit <短 hash>, built <UTC 時間>)` 與 `api.v1 <info.version>`，`-o json` 印 `{"version","commit","built","api_version"}`，不讀設定也不呼叫 API（E11-D036）。CLI 版本由 `-ldflags` 注入 `internal/platform/buildinfo`，沒有注入時（`go install`）用 module 版本；`api.v1` 版本是編譯時 `v1.yaml` 的 `info.version`。`v*` tag 的 GitHub Release 附 `mftiko_<tag>_<os>_<arch>.tar.gz`（darwin/arm64、darwin/amd64、linux/amd64、linux/arm64，只含 `mftiko`）與 `SHA256SUMS`，由 `release.yml` 的 `cli` job 以 `.github/scripts/build-cli.sh` 建立（E11-D035）。安裝、設定與 exit code 一覽見 [cli.md](cli.md)（E11-D037）。

**一期的部署（E12-D001–E12-D006）。** testnet 演練用兩台 Linux VM，一台一個 region。home region 的主機跑 etcd、NATS、Postgres、SYM、md.fetch、API、console、controller 與三種 agent，遠端的主機跑 etcd 與 sts-agent。每個 region 的 etcd 一期是單一 member，NATS 只有一台 server（P16 未定）。服務由 systemd 管，agent 不跑在 container 裡。host binary 隨 `v*` tag 發佈成 `mftiko-server_<tag>_linux_amd64.tar.gz`（`bin/`、`web/`、`systemd/`），跟 CLI 共用一份 `SHA256SUMS`。解開到 `/opt/mftiko/releases/<tag>/`，`/opt/mftiko/current` 是 symlink，unit 執行 `current/bin/…`；換版不覆寫舊檔，跑著的 shim 與 worker 繼續用舊版（E01-D003）。安裝與換版是 tarball 裡的 `bin/mftiko-release`（root 執行）：`fetch` 下載 GitHub Release 並以 `SHA256SUMS` 核對，`install` 解開到新目錄且不覆寫，`switch` 先跑該版 `mftiko-migrate up`（失敗則不動 `current`），再安裝該版 unit、`daemon-reload`、原子換掉 `current`，只重啟本機有啟用、`ExecStart` 指到 `current/bin/` 的 SYM、md.fetch、API、controller 與三種 agent，然後 gc；`rollback` 把 `current` 指回上一版並重啟，不跑 migration。`mftiko-migrate` 只有 `up` 與 `status`，沒有 `down`。`up` 依編號套用嵌入的 `*.up.sql`，跳過 `schema_migrations` 已紀錄且 sha256 相符的檔案；每個檔案與它的紀錄在同一個交易，先拿 `pg_advisory_lock`，兩台主機一次只跑一個。已套用檔案的 sha256 或 name 與紀錄不同，或紀錄沒有對應檔案，就停、不動 `current`。migration 只做向後相容的新增，不支援不能放進交易的 SQL。gc 留最近 3 版與 `current`，`/proc/<pid>/exe` 指著的不刪（E12-D022–E12-D032）。真實換版演練在 #385。狀態在 `/var/lib/mftiko/<服務>/`，設定與祕密在 `/etc/mftiko/<服務>/`，etcd 密碼用 `EnvironmentFile=`，不用 `LoadCredential=`。每個服務一個 Unix 使用者，shim 與 worker 沿用 agent 的使用者。一期只在 home region 的主機跑一個 controller 行程，不做熱備援；行程不在時由 systemd `Restart=always` 拉回（E12-D044、E13-D001）。每個 region 的 etcd 使用者都是 `controller`。密碼先讀 `MFTIKO_ETCD_PASSWORD_<region>`（region 名稱原樣接在後面），沒有或是空的再用 `MFTIKO_ETCD_PASSWORD`；`-etcd-password` 只覆寫後面這個 fallback，不蓋過 region 的環境變數（E12-D045、E13-D012）。部署 JSON 的 region 可寫 Go duration 字串 `dial_timeout`、`request_timeout`、`stale_after`。沒寫或 0 就是現在的預設：dial 5 秒、不加額外的 unary 逾時、過舊 15 秒。不另加命令列旗標（E12-D046）。這三個欄位給 controller 用。agent 與 API 讀同一份檔案時收下它們，不因此改自己的 dial 或 W8。`mftiko-release switch` 會重啟已啟用的 controller，不刪 etcd 裡的需求。搬 home region 時先停掉舊的（`disable --now`，否則 `Restart=always` 會拉起來），把 `instances.controller` 改成一致，再在新的 home 主機啟動；兩個 home 不同的 controller 不要重疊（E13-D038）。etcd 開 auth，token 是 jwt（ES256，ttl=5m）。`mftiko-etcd-roles -apply` 只補角色表缺少的項目。密碼主本在主機 A 的 `/etc/mftiko/etcd/`。controller 的密碼仍先讀 `MFTIKO_ETCD_PASSWORD_<region>`，沒有再用 `MFTIKO_ETCD_PASSWORD`（E12-D045）；`-apply` 預設各 region 同一個密碼，也可以各 region 不同。etcd 與 NATS 一期不開 TLS（E12-D049–E12-D053）。細節見 [operations.md](operations.md)。安裝與換版見 [release.md](release.md)，權限見 [operations.md](operations.md)。

**systemd（E12-D016–E12-D021）。** agent 的 unit 是 `KillMode=process`、`OOMPolicy=continue`：shim 留在 agent 的 cgroup，`systemctl stop` 與 `restart` 只結束 agent，新的 agent 收養。沒有 `PrivateTmp=`、`ProtectSystem=`、`RuntimeDirectory=`；狀態目錄是 `StateDirectory=mftiko/<服務>`。沒有 `ExecStop=`，systemd 送 SIGTERM，`TimeoutStopSec=30s`，逾時的 SIGKILL 只打到 agent。controller、API、SYM、etcd、NATS 用預設的 `KillMode=control-group`。全部 unit 是 `Restart=always`、`RestartSec=1s`、`StartLimitIntervalSec=0`。`systemctl kill` 不受 `KillMode=` 限制，會殺掉整個 cgroup，包括 worker。etcd 與 NATS 的 unit 跑官方 binary；Postgres 用發行版的 unit。見 [operations.md](operations.md)。

## 1. 版本與相容

shim 與 worker 會比 agent 活得久（E01-D003），所以**版本偏差是常態**，沒有全域的 `pv`。

- 每份契約是一個 protobuf package：`mftiko.<contract>.v<major>`。
- **同一個 major 內只做相容擴充**：加欄位、加 oneof 分支、加 enum 值。讀取端必須容忍未知欄位與未知 enum 值。CI 對每個 release 跑 `buf breaking`。
- 不相容的改動開新 major，仍有對端使用舊 major 的期間兩者並存。

| 契約 | 協商 | 必須支援的範圍 |
|---|---|---|
| E | 不協商。etcd 的值只做相容擴充；不相容時換 key 根（`/mftiko/v2/`） | — |
| C3 | agent 在 `Attach` 列出支援的 shim major；沒有交集時只剩 `Signal`（§4.2） | 仍在跑的所有 shim major |
| C4 | worker 在 `Hello` 列出支援的 C5 契約 | 三種 worker 都從 artifact 起（§8），版本可能和 agent 不同：部署時以 manifest 的 `contracts` 檢查，執行時以 `Hello` 協商。偏差最久的是 STS：策略以某一版 SDK 編譯，會跑很久 |
| C5 | agent 依 `Hello` 選擇；都不支援時只做信號級的管理 | 目前與前一個 major |
| C6 | 不協商。只做相容擴充；不相容時換 subject 根 | — |
| A | 不協商。路徑帶 major（`/api/v1`），同一個 major 只做相容擴充，讀取端忽略不認得的欄位；不相容時開新路徑 | 目前的 major |
| L | 不協商。protobuf package 是 `mftiko.log.v1`，同一個 major 只做相容擴充（E14-D003）。HTTP 路徑是 `/v1/sessions/{session_id}/logs/{stream}` 與 `/v1/sessions/{session_id}/logs/export`（§11） | 目前的 major |
| S | 不協商。與 C6 的 `sym` 共用 package `mftiko.sym.v1`，同一個 major 只做相容擴充；不相容時開新 major（E22-D006） | 目前的 major |

編碼一律是 protobuf，理由是 `buf breaking` 能機械地檢查相容性。唯一的例外是 `md.f`：protobuf 前面加一段由版本決定長度的二進位 envelope（v1 是 40 bytes），給 SDK 的 prehook 不解碼就能讀（§7.1、E08-D003、E04-D005–E04-D011）。契約 L 的每一則也是 protobuf（`mftiko.log.v1.Frame`），前面加 varint 長度（E14-D003、§11）。策略事件紀錄（§12）不是行程之間的契約，是 SDK 寫在 session volume 的檔案：固定 40 bytes 的框頭加收到或送出的原始 bytes，不另外編碼（E20-D002）。它的相容靠檔頭的 `format_version` 與只增不改的 kind（E20-D008），`buf breaking` 不檢查。API 的契約 A 不屬於平台內部，是 OpenAPI 描述的 JSON，相容性以 `oasdiff breaking` 檢查（E10-D002）。定案前（E10-20，E10-D018、E10-D046）CI 照跑，印出報告但不擋；比較的 base 沒有這份規格就略過。E10-20 起不相容的改動會擋。

`cmd/mftiko` 是契約 A 的客戶端，不是另一份契約（E11-D001）。exit code、表格、分頁、部分可用的警告、設定檔、帳號命令、session 檔，以及 session 與 record 命令、`session watch` 與 `--wait`、`session logs` 與 `session export-logs` 是客戶端的慣例（E11-D003–E11-D034、E14-D031–E14-D035），不改 `contract/openapi/api/v1.yaml`，也不改 `info.version`。

**草案與定案（DECISIONS E00-D007）。** 上面的相容規則只約束定案的契約。草案可以自由改：`buf.yaml` 的 `breaking.ignore` 列出草案的檔案，CI 不擋；定案的 EPIC 把自己的檔案移出清單，寫進完成標準。`sym.proto` 已定案（E2-10）。`mdctl.proto`、`md.proto`、`read.proto` 已定案（E4-12，E04-D060）。`read.proto` 依 E08-D065 曾回到草案，E08-D066 的後續在 #241 合併後再次定案，從 `breaking.ignore` 移出。`md.proto` 的變更是純新增，維持定案。`tdctl.proto` 已定案（E6-15，E06-D029）。`td.proto` 在 E6-15 定案之後，依 E06-D033 曾回到草案。E06-D034 的後續在 #242 合併後再次定案，從 `breaking.ignore` 移出。`client_order_id` 的版面不變，仍是定案。`state.proto`、`session.proto`、`stsctl.proto` 與 §8 的 artifact manifest 已定案（E9-12，E09-D027）；三個 package 的 `selector.proto` 留在草案到 E5（E09-D091）。manifest 不是 proto，相容規則見 §8.2（E09-D093）。C3 的 `shim.proto` 與 C4 的 `worker.proto`、`common.proto` 已定案（E09-D094）。exchange 的 adaptor 介面已定案（E3-17）；它是 Go 介面，沒有 proto，`buf breaking` 不檢查它。契約 L 的 `log.proto` 從 #437 起留在 `breaking.ignore`，E14 定案時移出。契約 S 的 `sym/v1/service.proto` 在 E22-04 建檔時進 `breaking.ignore`，E22-09 定案並移出（E22-D006、E22-D016）。其餘仍是草案。

| 契約 | 檔案 | 兩端 | 狀態 | 定案 |
|---|---|---|---|---|
| E | `state.proto` | API server、controller、三種 agent | 定案 | agent 紀錄在 E1；需求、指派、ack 在 E9 |
| E、C5 | `session.proto` | API server、controller、STS agent、session worker | 定案 | E9 |
| C3 | `shim.proto` | agent ⇄ shim | 定案 | E1 |
| C4 | `worker.proto`、`common.proto` | shim ⇄ worker | 定案 | E1 |
| C5 | `mdctl.proto` | MD agent ⇄ conn worker | 定案 | E4 |
| C5 | `tdctl.proto` | TD agent ⇄ account worker | 定案 | E6 |
| C5 | `stsctl.proto` | STS agent ⇄ session worker | 定案 | E8、E9 |
| E、C5 | `session/v1/selector.proto`、`state/v1/selector.proto`、`stsctl/v1/selector.proto` | API server、controller、MD agent、STS agent、session worker | 草案 | E5（DECISIONS E09-D091） |
| C6 | `md.proto`、envelope（§7.1） | conn worker ⇄ session worker | 定案 | E4 |
| C6 | `read.proto` | conn worker、md.fetch ⇄ session worker | 定案 | E4、E8 |
| C6 | `td.proto` | account worker ⇄ session worker | 定案 | E6 |
| C6 | `client_order_id`（§2） | session worker ⇄ TD、落庫的歸屬 | 定案 | E6 |
| C6 | `sym.proto` | SYM ⇄ STS、MD、TD | 定案 | E2 |
| §8 | artifact manifest（§8.2、§8.4 的 config） | `mftiko-pack`、CI、STS agent ⇄ 三種 agent | 定案 | E9（E09-D093） |
| A | `contract/openapi/api/v1.yaml` | console、CLI ⇄ API server | 定案（CI 跑 lint 與 `oasdiff breaking`，不相容的改動擋下，E10-D116） | E10（E10-D018） |
| L | `log.proto` | API server ⇄ STS agent | 草案（`breaking.ignore`，E00-D007） | E14 |
| S | `sym/v1/service.proto` | 外部服務 ⇄ SYM | 定案（E22-D016） | E22 |
| C4、C5、C6 | MD worker 的實作契約（§13） | 自訂的 MD worker ⇄ shim、MD agent、策略 | 定案 | E24 |
| C4、C5、C6 | TD worker 的實作契約（§14） | 自訂的 TD worker ⇄ shim、TD agent、策略 | 定案 | E24 |
| — | 策略事件紀錄的檔案（§12，`sdk/eventlog`） | Go SDK ⇄ `mftiko-eventlog dump`、`sdk.Replay` | `format_version` 1，kind 只增不改（E20-D008） | E20 |
| — | exchange 的 adaptor 介面（DECISIONS E00-D006、E03-D002、E03-D003、E04-D020：sans-I/O 的 codec，REST 是 `Call`，`Used.ResetAt` 是計數器歸零時間，傳輸由 worker 執行） | exchange ⇄ MD、TD、SYM | 定案 | E3 |

## 2. 識別碼與慣例

| 名稱 | 形式 | 由誰分配 |
|---|---|---|
| instance 名稱 | `^[a-z][a-z0-9-]{0,63}$`，慣例是 `{plane}-{region}-{n}`（`md-tw-1`），拆 region 後仍然全域唯一 | 部署設定 |
| `session_id` | 6 個小寫 hex，隨機產生。存活與保留期內唯一：W5 刪掉 spec 之後可能被新 session 重用，只影響以它為鍵的歷史（DECISIONS E10-D007） | API |
| `api_id` | `int64`，1 到 2⁵³−1 隨機產生（JavaScript 的 number 表示得精確），所有 TD instance 之間唯一（DECISIONS E10-D008） | API |
| worker key | `sts/<session_id>`、`td/<api_id>`、`md/<venue>/<route>/<n>`（DECISIONS E04-D003）；宣告的 MD 實作是 `md/src/<source_id>`（§13.1） | 各 agent |
| `source_id` | 16 個小寫 hex。一個 MD 實作的宣告（`repository`、`code`、`params`、`api_id`）的 SHA-256 前段；宣告相同就相同（§13.1、DECISIONS E24-D003） | API |
| incarnation | `uint32`，每個 worker key 從 1 起各自遞增；只保證遞增，可以跳號。存在 `/{plane}/{inst}/incarnation/{h}`，spawn 前取號（§3.2 W6） | 各 agent |
| agent epoch | `int64`，持久化在 `/{plane}/{inst}/epoch`，agent 每次當選加 1（§3.2）。不用 etcd revision：不同 cluster 的 revision 不能比較，cluster 重建時 revision 也會從頭開始 | agent |
| `Version` | `(epoch, seq)`，字典序比較。agent 推給 worker 的指令都帶它；`seq` 在同一個 agent 進程內遞增 | agent |
| generation | session spec key 的 `mod_revision`（§3.2），只在該 key 所在的 cluster 內比較 | etcd |
| UniversalTicker | `<Venue>_<Category>_<SYMBOL>`，照抄 mftik（E02-D001）。給人寫設定與 spec 的字串（E02-D003）。系統內部不拿它當商品身分，載入 spec 時解成 UID。Venue 是 CamelCase（`BinanceUM`、`Okx`）；Category 是 `Spot`、`Perp`、`Inverse`、`Future`、`Option`；SYMBOL 是 base＋quote 不加分隔，到期合約加 `-YYMMDD`，期權再加 `-STRIKE-C`／`-P`。strike 先依 `spell_strike` 正規化再拼（E02-D003）：`6400.0` 與 `6400` 是同一個 ticker，小數點寫成 `D`（`6D4`）。不含 `_` 以外的分隔、不含 `.` | SYM（由 listing 推得） |
| symbol UID | SYM 分配的隨機整數，唯一且永不重用，不是單調序號（E02-D003）。活躍表與終結表的主鍵，兩張表合在一起唯一，跟列一起持久化：重啟與重載都不改它。搬到終結表時不變；同一個 ticker 下架再上市是新的 UID；碰撞時 SYM 重試。契約型別 `uint32`，範圍 `1..4294967295`（`1..2^32-1`），0 非法。Postgres 欄位是 `bigint`，`CHECK (uid BETWEEN 1 AND 4294967295)`（§10 P13） | SYM |
| venue | 市場，UniversalTicker 的第一段，CamelCase：`Binance`、`BinanceUM`、`BinanceCM`、`BinanceEO`、`Okx`、`Bybit`。一條連線的公開行情、一組商品（E04-D003） | 程式（`internal/exchange`） |
| 帳號種類 | api_id 是什麼：收哪種憑證、可以交易哪些 venue 的商品：`Binance`、`BinanceUM`、`BinanceCM`、`BinanceEO`、`BinancePM`、`Okx`、`Bybit`。和 venue 是兩個獨立的 enum，名稱可能相同，不可互查。`BinancePM` 只是帳號種類，交易 `Binance`、`BinanceUM`、`BinanceCM` 的商品，依 ticker 的 venue 路由，沒有 `BinancePM_*` 這種 ticker（E03-D001） | 程式（`internal/exchange`） |
| exch_ticker | 交易所自己的寫法，只出現在 adapter 與 SYM。反查要帶 venue 與 category：一個帳號種類可能交易多個 venue（BinancePM），統一帳戶的 venue 上同一個寫法可能是兩個商品（Bybit 現貨與 linear 的 `BTCUSDT`） | 交易所 |
| topic | `bestquote`、`trade`、`aggtrade`、`orderbook_delta`、`ticker`、`liquidation`、`funding_rate`、`open_interest`、`greeks`、`mark_price`、`kline_<interval>`（interval 是 `1m`、`4h`、`1mo` 這類正規寫法）。前面幾個沿用 mftik 的名稱（E02-D002）。各 venue 的支援見下方 | — |
| feed key | `<topic>.<UniversalTicker>`。spec 裡寫這個字串；載入時 ticker 才解成 UID（E02-D003）。NATS subject 是 `md.v1.f.{inst}.{topic}.{ticker}`（E04-D055）：用人讀的名字，不用 UID | — |
| atom id | `<venue>:<route>:<channel>`，只出現在 MD 內部與 `mdctl`。channel 是交易所的訂閱參數，逐字照抄，可能含 `:` 與 `.`，所以只切前兩個 `:`。route 是身分的一部分：同一個 channel 字串可能出現在不同 route（Bybit 現貨與 linear 的 `publicTrade.BTCUSDT`）（E02-D002） | MD adapter（由解析後的商品推得） |
| route | 同一個 venue 裡 atom 所屬的 WS 路徑，一個小寫單字，例如 OKX 的 `public`、`business`，Bybit 的 `spot`、`linear`；只有一條路徑的 venue 是 `default`（E04-D003） | MD adapter |
| `algo_id` | `uint32`，1–1023（10 bits），0 保留。訂單的命名空間，跨 session 不變；一個 session 可以有多個。只需在同一個帳號內唯一；同一個帳號上同時只屬於一個非 terminal 的 session：API 建立時以副本做 best-effort 檢查，STS agent 檢查它自己 instance 上的 session，其餘由使用者保證（DECISIONS E06-D002、E06-D016、E09-D017、E10-D012） | spec（`AccountDecl.algo_ids`） |
| `client_order_id` | uint64 `ver(4) \| algo(10) \| ts_ms(40) \| seq(10)`，以十進位字串傳。`ts_ms` 自 2026-01-01 UTC 起算，同一個進程內單調；時鐘倒退沿用上次的值。`seq` 一個進程一顆計數器，所有 algo、所有帳號共用，每毫秒 1024 個（0..1023），用完往前借毫秒且不設上限，所以 `ts_ms` 可能超前牆鐘（實務上要每秒超過一百萬筆，E08-D011、E08-D012）；`ver` 只用 1–7，最高位為 0（E06-D002） | session worker |

- 十進位數（價格、數量、金額、費率、tick 與 step 等）一律是 `double`，Go 裡是 `float64`，不用字串。解析、寫出、比較的規則見 DECISIONS E00-D008 與 `contract/wire/decimal`。缺值是不設的 optional 欄位，不送 NaN。時間一律是 `int64` unix 奈秒，欄位名以 `_ns` 結尾。
- worker 的本機檔名與 etcd key 用 `h = hex(sha256(worker key))[:16]`。

### topic

各 venue 支援哪些 md topic，以這裡的表為唯一來源（E04-D061、E04-D063）。表由 `go generate ./exchange/topicdoc` 從各 venue 的 `Topics()` 產生；測試比對這段與程式，不一致則 CI 失敗（E04-D062）。

<!-- topic-support -->
`Binance` 是現貨。支援欄是 `Topics()` 有沒有這一列。Absent 是該列的欄位，沒有則為 —。route 是 `Atom` 對這個 venue 宣告的每個 category 回傳的路徑，依 category 順序去重；探針商品是 `BTCUSDT`，非現貨的 `ContractSize` 是 1。`Atom` 拒絕的 category 不列入。kline 是一列，interval 寫在支援欄，順序與 `Topics()` 相同。`Topics()` 為空的不列：`BinanceCM`、`BinanceEO`。

| topic | BinanceUM 支援 | BinanceUM Absent | BinanceUM route | Binance 現貨 支援 | Binance 現貨 Absent | Binance 現貨 route | Bybit 支援 | Bybit Absent | Bybit route | Okx 支援 | Okx Absent | Okx route |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `bestquote` | 有 | — | `public` | 有 | — | `default` | 有 | — | `spot`、`linear` | 有 | — | `public` |
| `trade` | 有 | — | `public` | 有 | — | `default` | 有 | — | `spot`、`linear` | 有 | — | `public` |
| `aggtrade` | 有 | — | `market` | 有 | — | `default` | 沒有 | — | — | 沒有 | — | — |
| `orderbook_delta` | 有 | — | `public` | 有 | — | `default` | 有 | — | `spot`、`linear` | 有 | — | `public` |
| `ticker` | 有 | — | `market` | 有 | — | `default` | 有 | — | `spot`、`linear` | 有 | `ChangePct24h` | `public` |
| `liquidation` | 有 | — | `market` | 沒有 | — | — | 有 | — | `linear` | 沒有 | — | — |
| `funding_rate` | 有 | `IntervalS` | `market` | 沒有 | — | — | 有 | — | `linear` | 有 | — | `public` |
| `open_interest` | 沒有 | — | — | 沒有 | — | — | 有 | — | `linear` | 有 | — | `public` |
| `greeks` | 沒有 | — | — | 沒有 | — | — | 沒有 | — | — | 沒有 | — | — |
| `mark_price` | 有 | — | `market` | 沒有 | — | — | 有 | — | `linear` | 有 | `IndexPrice` | `public` |
| `kline` | 有；`1m`、`3m`、`5m`、`15m`、`30m`、`1h`、`2h`、`4h`、`6h`、`8h`、`12h`、`1d`、`3d`、`1w`、`1mo` | — | `market` | 有；`1m`、`3m`、`5m`、`15m`、`30m`、`1h`、`2h`、`4h`、`6h`、`8h`、`12h`、`1d`、`3d`、`1w`、`1mo` | — | `default` | 有；`1m`、`3m`、`5m`、`15m`、`30m`、`1h`、`2h`、`4h`、`6h`、`12h`、`1d`、`1w`、`1mo` | — | `spot`、`linear` | 有；`1m`、`3m`、`5m`、`15m`、`30m`、`1h`、`2h`、`4h`、`6h`、`12h`、`1d`、`1w`、`1mo` | — | `business` |
<!-- /topic-support -->

```proto
// file: mftiko/common/v1/common.proto
syntax = "proto3";

package mftiko.common.v1;

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1;commonv1";

message WorkerRef {
  string key = 1;
  uint32 incarnation = 2;
}

// agent 推給 worker 的指令版本，以 (epoch, seq) 的字典序比較。
// epoch 是持久化的計數器，不是 etcd revision，所以換 cluster 之後仍然單調。
message Version {
  int64 epoch = 1;
  uint64 seq = 2;
}

message Condition {
  string type = 1;
  bool status = 2;
  string reason = 3;
  string message = 4;
  int64 at_ns = 5;
}

message Error {
  string code = 1;
  string message = 2;
  bool retryable = 3;
  map<string, string> details = 4;
}

// worker 宣告的結束方式（E01-D007）。
enum Outcome {
  OUTCOME_UNSPECIFIED = 0; // 沒有宣告：被殺，或在 Hello 之前就死了
  OUTCOME_DONE = 1;        // 正常結束：Stop，或策略呼叫 Exit
  OUTCOME_INIT_FAILED = 2; // Init 或 Start 失敗、逾時
  OUTCOME_FAILED = 3;      // 主動 fail
  OUTCOME_CRASHED = 4;     // hook panic 或回傳 error；OnStop 已跑
  OUTCOME_HUNG = 5;        // hook 卡太久，watchdog 結束；OnStop 沒跑
}

message ExitInfo {
  int32 code = 1;   // 被 signal 結束時為 -1
  int32 signal = 2; // 0 表示正常 exit
  int64 at_ns = 3;
  Outcome outcome = 4;
  string reason = 5;
  bool on_stop_completed = 6;
}

// 交易共用的 enum：行情的成交與強平、TD 的訂單、SDK 都用這一份（DECISIONS E00-D006）。
// exchange 的 adaptor 另有同名型別，數值與這一份以及 td.v1 的 OrderStatus 相同，worker 以型別轉換映射（E03-D002）。
enum Side {
  SIDE_UNSPECIFIED = 0;
  SIDE_BUY = 1;
  SIDE_SELL = 2;
}

enum OrderType {
  ORDER_TYPE_UNSPECIFIED = 0;
  ORDER_TYPE_LIMIT = 1;
  ORDER_TYPE_MARKET = 2;
}

enum TimeInForce {
  TIME_IN_FORCE_UNSPECIFIED = 0;
  TIME_IN_FORCE_GTC = 1;
  TIME_IN_FORCE_IOC = 2;
  TIME_IN_FORCE_FOK = 3;
  TIME_IN_FORCE_POST_ONLY = 4;
}
```

## 3. 控制面：etcd

**cluster 與路由（E00-D005）。** 每個 region 一個 etcd cluster。所有存取經過路由函數 `clusterFor(instance)`，依 key 歸屬的 instance 所在的 region 決定連哪個 cluster。歸屬的規則是「會依據這個 key 行動的那個 agent」：

| key | 歸屬 |
|---|---|
| session spec、STS 的指派、status | STS 所在的 region |
| 需求項目、ack／nack | provider（MD／TD）所在的 region。TW 的 session 要 JP 的行情，controller 就寫進 JP 的 cluster |
| controller 的 election、epoch、agent | controller 的 home region（部署設定，DECISIONS E09-D007） |
| controller 的 writer | 每一個 controller 會寫入的 cluster 各一份 |
| 其他（election、epoch、writer、agent、worker、incarnation、selector、placement、帳號） | 該 instance 所在的 region |

只有 controller 和 API server 會連多個 cluster；三種 agent 都只連自己 region 的。下表的 key 路徑在每個 cluster 裡都一樣，差別只在存在哪個 cluster。

### 3.1 key 結構

根是 `/mftiko/v1`。表中「綁 lease」指 key 綁在哪個 etcd lease 上：該 lease 過期，key 由 etcd 自動刪除。只有一種 lease，就是 W2 參選用的選主 session（W7）。

| key | 值 | 寫入者 | watch 者 | 綁 lease |
|---|---|---|---|---|
| `/sts/{inst}/spec/{session_id}` | `SessionSpec` | API server | controller、STS agent | — |
| `/sts/{inst}/demand/{session_id}` | `SessionDemand`（STS 的指派） | controller | STS agent | — |
| `/sts/{inst}/status/{session_id}` | `SessionStatus` | STS agent；etcd 角色另給 `api` 寫入權（E10-D040） | controller、API server | — |
| `/td/{inst}/account/{api_id}` | `Account`：帳號的權威在 Postgres。E21-06a 在建立 session 時，把副本投影寫進該 session 的 `td_instance`；帳號更新改寫所有現存副本（DECISIONS E21-D002、E21-D005、E21-D048） | API server | TD agent | — |
| `/td/{inst}/pubkey` | 這個 instance 的公鑰，格式同 `mftiko-seal pubkey`。當選後寫入；解析成同一把就不覆寫；不綁 lease（E21-D004、E21-D035） | TD agent | API server | — |
| `/md/{inst}/account/{api_id}` | `Account`：宣告的 source 以 `api_id` 指名的帳號，同一種投影，以這個 MD instance 的公鑰封裝（E24-D006、E24-D020） | API server | MD agent | — |
| `/md/{inst}/pubkey` | 這個 MD instance 的公鑰，規則同 `/td/{inst}/pubkey`。沒有給 `-seal-key` 就沒有這把 key（E24-D020） | MD agent | API server | — |
| `/td/{inst}/scope/{api_id}/{uid}` | 不補零的十進位 `since_ns`，只往小改；不刪（E21-D009、E21-D067） | TD agent | API server | — |
| `/md/{inst}/demand/{session_id}/{entry}` | `DemandEntry` | controller | MD agent | — |
| `/td/{inst}/demand/{session_id}/{api_id}` | `DemandEntry` | controller | TD agent | — |
| `/md/{inst}/ack/{session_id}/{entry}` | `EntryStatus` | MD agent | controller | — |
| `/td/{inst}/ack/{session_id}/{api_id}` | `EntryStatus` | TD agent | controller | — |
| `/{plane}/{inst}/election` | etcd election | agent | — | 選主 session |
| `/{plane}/{inst}/epoch` | 20 位補零的十進位 epoch | agent | — | — |
| `/{plane}/{inst}/writer` | 20 位補零的十進位 epoch；在這個 agent 會寫入的**每一個** cluster 各有一份 | agent | — | — |
| `/{plane}/{inst}/agent` | `AgentRecord` | agent | controller、API server | 選主 session |
| `/{plane}/{inst}/worker/{h}` | `WorkerStatus` | agent | controller、API server | — |
| `/{plane}/{inst}/incarnation/{h}` | 十進位，這個 worker key 最近取到的 incarnation（§3.2 W6） | agent | — | — |
| `/md/{inst}/selector/{spec_hash}` | `SelectorState` | MD agent | — | — |
| `/md/{inst}/placement/{atom_hash}` | `Placement` | MD agent | — | — |
| `/ctl/controller/election` | etcd election | controller | — | 選主 session |
| `/ctl/controller/epoch` | 20 位補零的十進位 epoch | controller | — | — |
| `/ctl/controller/writer` | 同 agent 的 writer；在 controller 會寫入的每一個 cluster 各有一份 | controller | — | — |
| `/ctl/controller/agent` | `AgentRecord`（`plane` 是 `ctl`） | controller | API server | 選主 session |
| `/retired/{inst}` | instance 名稱（UTF-8）；讀者只看 key 在不在 | API server | controller、該 instance 的 agent、API server | — |

`{plane}` 是 `sts`、`md`、`td`。controller 的 instance 名稱固定是 `controller`：每個 controller 進程都用它，即使兩個進程對 home region 的設定不一致，也會在每個 cluster 搶同一把 writer key，互相 fence（W2）。MD 的 `{entry}` 是 `feed/{feed key}` 或 `select/{selector 名稱}`。需求與 ack 的 key 不再帶 `{sts_inst}`：寫入者是 controller，`session_id` 對所有歷史唯一，足以當 owner 的身分。

**`api` 角色（E10-D040、E10-D041）。** 角色由部署的 instance 清單產生（`AuthTables`；`mftiko-etcd-roles` 印出同一份）。每個 cluster 的使用者 `api` 讀 `/mftiko/v1/` 全部，寫該 region 每個 STS instance 的 `spec/` 與 `status/`、每個 TD 與 MD instance 的 `account/`，以及該 region 每個 agent instance 的 `/retired/{inst}` 這一把 key（不刪，§3.7）。`/td/{inst}/pubkey` 與 `/md/{inst}/pubkey` 由該 instance 的 agent 寫，`api` 與其他 instance 寫不了（E21-D004、E24-D020）。該 agent 只讀自己的這把 key。`/td/{inst}/scope/` 由同一個 TD agent 寫，只往較小的 `since_ns` 改，不刪；`api` 讀得到、寫不了（E21-D009、E21-D067）。既有 cluster 要再套一次角色表，這段寫入權才補得上。`demand/`、`ack/`、`agent`、`worker/`、`writer`，以及其他 instance 的前綴，etcd 拒絕。上表其餘列的寫入者與這個角色一致。

`status` 的寫入者仍是 STS agent。etcd RBAC 不分寫入與刪除：W5 要刪 `status/`，`api` 只能拿這個前綴的整個寫入權，所以 etcd 擋不住 `api` 寫 status。W1「status 只有 STS 寫」在 status 上只靠 API 程式守，不靠 etcd。這是刻意的缺口。正向測試記錄「`api` 寫得進 status」。不改成由 STS 清 status，那會推翻 E10-D017。測試補在 `internal/platform/state` 的 `TestRBACEnforced`，用 etcdtest 開 auth 的真 etcd 跑：正向是讀全部、寫 spec、寫 account、刪 status、寫 status；負向是上面那些被拒絕的寫入。

### 3.2 寫入規則

- **W1 單一寫入者。** 每個前綴只有表中的那一個寫入者。API server 不參選，它的寫入怎麼滿足 W1 見 W10。
  - etcd 開 auth 與 RBAC，由 etcd 自己強制這條：每個進程在它連的每個 cluster 有自己的使用者，agent 用 instance 名稱，controller 用 `controller`，API server 用 `api`。角色只給讀寫上表寫入者欄裡屬於它的 key（`status/` 的例外見 §3.1）：agent 只在自己 region 的 cluster 有使用者，讀自己 instance 的前綴、寫自己的 key，不寫任何 `demand/`；controller 讀全部，寫 `/ctl/controller/` 與該 region 每個 agent instance 的 `demand/`；API server 讀全部，寫該 region 的 `spec/`、`account/`，並依 W5 刪除 `status/`，另寫該 region 每個 agent 的 `/retired/{inst}` 這一把 key、不刪。TD agent 另寫自己的 `/td/{inst}/pubkey` 這一把 key；`api` 與其他 instance 寫不了（E21-D004）。該 agent 只讀自己的這把 key（§3.7）。`/td/{inst}/scope/` 由該 TD agent 寫，只往較小的 `since_ns` 改，不刪；`api` 與其他 instance 寫不了（E21-D009、E21-D067）。既有 cluster 要再套一次角色表，這段寫入權才補得上。etcd 給的是 `status/` 整個前綴的寫入權，擋不住寫入；這個缺口是刻意的（§3.1、E10-D040），W1 在 status 上只靠 API 程式守。
  - 角色表由部署的 instance 清單產生（`mftiko-etcd-roles`，實作是 `internal/platform/state` 的 `AuthTables`）。`mftiko-etcd-roles -apply` 以 root 呼叫 `EnsureAuth`，只補 cluster 缺少的 role、user 與 permission，不刪多出來的。新 user 的密碼在 `-secrets` 的同名檔案，沒有檔案就先產生再寫檔（0600）；已有的 user 不改密碼。帳密主本、輪換順序與 jwt 金鑰見 [operations.md](operations.md)（E12-D049–E12-D053）。
  - token 是 JWT，ES256，`ttl=5m`（E12-D051）。過期，或使用者與角色變更之後（auth revision 變了），client 自動重新認證，進行中的 watch 與 lease keepalive 不受影響。簽章金鑰換掉之後舊 token 被拒，client 同樣重新認證，服務不用重啟。
- **W2 寫入以 writer key 為條件。** agent 與 controller 都照這個流程；controller 的 key 在 `/ctl/controller/` 底下，在 home region 參選。
  1. agent 在自己 region 的 cluster 參選 `/{plane}/{inst}/election`（etcd `concurrency.Election`）。
  2. 當選後以 txn 把 `/{plane}/{inst}/epoch` 加 1，得到 epoch E。這也是 C3 `Attach` 帶的 epoch。cluster 從快照還原之後，epoch 是快照時的值，比 shim 接受過的小：agent 與 controller 起來之前，以 root 把該 region 的 epoch 加上還原時的 bump（`mftiko-etcd-backup -raise-epochs -by <bump>`，DECISIONS E12-D056）。epoch 每加 1 都是一次寫入，增加得不比 revision 快，所以加上同一個 bump 就大於快照之後用過的任何 epoch。
  3. 在每一個要寫入的 cluster，以 txn 把 `/{plane}/{inst}/writer` 改成 E，條件是原值小於 E 或不存在（值是 20 位補零的十進位，位元組比較就等於數值比較），並記下這次寫入的 `mod_revision` R。
  4. 之後在該 cluster 的每一次寫入都是 txn，條件是 writer key 的 `mod_revision` 仍然等於 R。被取代的舊 agent 寫不進去。

  fencing 因此只依賴「被寫入的那個 cluster」裡的 key，跨 cluster 寫入時不需要跨 cluster 的 txn。

  controller 不等所有 cluster 都完成第 3 步才開始：每個 region 在第一次寫入之前才做，一個 region 連不上不擋其他 region。條件不變：一個 cluster 在第 3 步之前不寫入。任何一個 region 發現 writer key 已經是更大的 epoch，term 就結束，controller 停下所有動作並退出（DECISIONS E13-D005）。兩個 controller 的 home region 設定不一致時，每座 cluster 只由 home 在那裡的一方寫入，另一方寫到那裡就被取代（DECISIONS E13-D038）。term 以最後一次 keepalive 回應時間 + TTL − TTL/3 為期限（單調時鐘；TTL 用 server 回應的值；第一次回應前從 Grant 回應時間起算），期限到就以選主 session 遺失結束，不另外 revoke。這早於 server 端 lease 過期，所以舊 leader 在選主 key 被刪、新 leader 當選之前就停止寫入（DECISIONS E01-D012–E01-D016，E13-D039）。
- **W3 generation 就是 revision。** session spec 的 generation 是該 key 的 `mod_revision`。`SessionStatus.observed_generation` 是 STS agent 處理過的那個 `mod_revision`。
- **W4 list ＋ watch。** 讀取端先 list 前綴，再從該 revision（含）開始 watch，revision 不大於副本的事件直接丟掉。效果等同從加 1 開始，但 watch 的起點不會超過 cluster 目前的 revision；起點超過的話，etcd 會停發整條連線的 progress notification，cluster 安靜時就一直停著。收到 compacted 錯誤就重新 list。cluster 從快照還原時一律 `etcdutl snapshot restore --bump-revision <bump> --mark-compacted`，bump 是還原前的 revision 減快照的 revision 再加 10 億：cluster ID 不變，但 revision 不倒退、還原前的 revision 都已 compact，續 watch 收到 compacted 而重新 list；不 bump 的話，cluster 一追過副本的 revision，新歷史就疊在舊副本上（DECISIONS E12-D055）。處理邏輯是 level-triggered 的。實作是 `internal/platform/state` 的 `Mirror`。API server 每個 cluster 一個 `Mirror`，前綴是整個 `/mftiko/v1/`，不拆成多個前綴（DECISIONS E10-D025）。SSE 不走這個 Mirror：每條連線對每個 region 另開一條 watch，起點是 `Last-Event-ID` 裡該 region 的 revision 加 1；沒有帶到的 region 先 list，再從那個 revision 加 1 watch。compacted 送 `reset`（DECISIONS E10-D094）。Mirror 沒有歷史，接不上已經送出的事件。
- **W5 terminal 是吸收態。** session 進入 `DONE` 或 `FAILED` 之後，spec 再怎麼改都沒有效果。API 在保留期之後刪掉 spec 和 status。保留期預設 7 天，從 terminal 的 `SessionStatus.updated_at_ns` 起算，是 API 的部署設定（DECISIONS E10-D017）。掃描在每個副本既有的 reconcile 裡，每 30 秒以及 mirror 變動時，不另開迴圈（E10-D083）。`updated_at_ns` 比現在減去保留期更早才刪；沒有這個時間的 status 還沒開始計。先把最後的 status、結束時間、`state_out` digest 寫進 `session_records` 並關閉那一列，成功才刪 etcd（E10-D031）。Postgres 不可用則這輪不刪（E10-D080）。etcd 有 session 而 Postgres 沒有列時不刪、不補列，只記 error log 與計數器（E10-D081）。有 spec 時一個 txn 同時刪 spec 與 status，條件是兩者的 `mod_revision`；沒有 spec 的 status（STS 推完 `state_out` 寫回的）只以該 status 的 `mod_revision` 刪（E10-D082、E10-D042）。使用者也可以 `DELETE /api/v1/sessions/{session_id}` 立即刪除：非 terminal 回 409 `not_terminal`，成功與重複刪除回 204（E10-D084）。spec 被刪之後，STS agent 才清掉主機上這個 session 的 log 與目錄（§8.4、DECISIONS E10-D016）。
- **W6 incarnation 先取號再 spawn（DECISIONS E01-D006）。**
  1. agent 當選後 list `/{plane}/{inst}/incarnation/`，把每個 worker key 目前的號碼記在記憶體裡。這個前綴只有它寫，不需要 watch。
  2. spawn 前以一個 txn 取號。條件有兩個：writer key 的 `mod_revision` 仍是 R（W2）；incarnation key 的值仍是記憶體裡的 n，第一次 spawn 則是 `create_revision == 0`。成立就寫入 n＋1。
  3. txn 成功才 spawn，以 n＋1 當這個進程的 incarnation。writer 的條件不成立表示 agent 已被取代，不 spawn。incarnation key 的條件不成立表示記憶體裡的值錯了，重讀後重試。
  4. 取號之後 spawn 失敗，這個號碼就作廢，下次取新的。
  5. key 不刪：worker 停掉之後，同一個 worker key 還會再起來（MD 重新開到同一個連線編號、refcount 又回到 1 的 `api_id`）。刪掉的話它會從 1 重來，下游記得的號碼比它大，新進程的訊息會被當成遲到的舊訊息丟掉。唯一的例外是 STS：`session_id` 對所有歷史唯一，session 進入 terminal 之後同一個 key 不會再起來。STS agent 在 spec 不在、而且第一段清理已完成之後，於第二段刪掉這個 key（§8.4、DECISIONS E10-D016、E10-D020）。
  6. `SessionStatus.incarnation`、`WorkerStatus.worker.incarnation` 只是顯示，值從這裡來。
- **W7 agent 在不在，看 `AgentRecord`（DECISIONS E00-D004）。** agent 與 controller 都只有一個 etcd lease，就是 W2 參選用的選主 session。
  1. ack 與 `WorkerStatus` 不綁 lease，只有它的寫入者會刪它，所以「不存在」只有一種意思。
     - `WorkerStatus` 在 worker 確定不在之後才刪：`Release` 完成，或 shim 的 socket 與進程都已不存在。attach 失敗、逾時都不算，key 保留。
     - ack 在需求項目消失之後才刪。
  2. 只在值改變時寫：`WorkerStatus` 在階段或 `conditions` 改變時才寫，`Beat` 不進 etcd。`Report` 的其他欄位不進 etcd。md conn worker 的 `bus_up` 寫成 `conditions` 的 type `bus_disconnected`（E12-D062、E12-D063）。TD、STS 沒有這條，仍只在階段改變時寫。
  3. agent 每次當選，在第一次 reconcile 之前 list 自己的 `worker/` 與 `ack/`，和收養得到的 worker（§4.2）、目前的需求比對：有差異的重寫，多出來的照 1 的條件刪掉。和 controller 的 N5 是同一套做法。
  4. 比對完才寫 `AgentRecord`，綁在選主 session 的 lease 上。只有這一個寫入點，agent 的其他寫入碰不到它（實作是 `internal/platform/state` 的 `Term.PutRecord`）。同時寫上 `host`（`os.Hostname()`；取不到則空字串，不因此結束 term）與 `work_dir`（該行程的 `WORK_DIR`；controller 沒有 `WORK_DIR`，留空）（DECISIONS E10-D092）。STS 在同一個寫入點寫 `log_addr`（`-log-advertise`，預設 `<hostname>:7442`）。MD、TD、controller 留空（E14-D002、E14-D009）。term 一結束（session 斷了、被取代），session 就不再續約，`AgentRecord` 最晚在一個 TTL 之後消失；agent 正常停下時 revoke 這個 lease，立刻消失。`epoch` 說明是哪一個 term。
  5. 讀的一方把 ack、`WorkerStatus` 和寫入者的 `AgentRecord` 一起看：`AgentRecord` 在，值是新的（已經比對過）；不在，值是最後一次已知的狀態，可能已經過時。controller 對兩種情況的處理相同（§3.5）。instance 永久下線見 §3.7。
- **W8 需求過舊時保持現狀（DECISIONS E01-D009）。** agent 的 `demand/` 副本的 `LastContact` 超過門檻（預設 15 秒，部署設定）就是過舊。過舊時：
  1. 不依需求停 worker、不因為 spawn spec 變了而替換、不推 live config。恢復聯繫之後的下一輪才做。
  2. 重啟結束的 worker、對已初始化的 worker 送 `Start`，只在該平面的 Policy 允許時做（`KeepWhileStale`）。
  3. 不寫 `WorkerStatus`；恢復之後只寫有改變的（W7.2）。
  4. 收養（§4.2）、Release 已經結束且不再需要的 worker 照常。
- **W9 controller 和某個 region 斷線時保持現狀（DECISIONS E13-D006）。** controller 對每個 region 的 Mirror 看 `LastContact`，門檻是該 region 的 `stale_after`（部署 JSON；沒寫或 0 是 15 秒，與 W8 的預設相同，E12-D046）。過舊時：
  1. 寫入依 region 分開排隊，一個 region 寫不進去不擋其他 region。reconcile 把寫入交給佇列就繼續，不等結果；佇列裡同一個 key 只留最新的值（DECISIONS E13-D037）。過舊判定之前送出的寫入，在斷線期間卡在那個 region 的佇列裡，不擋 reconcile。
  2. 不做減法：不刪那裡的需求項目與 `SessionDemand`，不因為那裡的 ack 結束 session，也不因為那裡的 `READY` 放行 `start`（DECISIONS E13-D032）。STS 的 region 過舊時，那裡的 session 照 N4 繼續等。任一 provider region 過舊時，別的 region 的 `SessionDemand` 也先不刪（DECISIONS E13-D033）。
  3. `deps_timeout_s` 照常計時（N3）。
  4. 恢復聯繫之後的下一輪 reconcile 再對齊，只改有差異的（N6）。

  agent 自己和 etcd 斷線不是這一條：controller 看到的是它的 `AgentRecord` 消失，照 §3.5 處理。
- **W10 API server 的寫入（DECISIONS E10-D006）。** API server 不參選，可以多個副本，都用 etcd 使用者 `api`；W1 以角色為單位成立，副本之間的競態由 txn 的條件擋：
  1. 建立 spec：`create_revision == 0`。建立 spec 之前，先在 Postgres 的 `session_records` 寫一列 `pending`，寫入 etcd 之後標成 `created`（DECISIONS E10-D031）。建立帳號不再用這個條件：`api_id` 的唯一性是 Postgres 主鍵（E21-D002、E21-D030）。帳號投影寫進 etcd 時，已有的 key 若內容不同就覆寫。
  2. 結束 session：只改 `desired_state`（DECISIONS E13-D003），條件是 spec 的 `mod_revision` 等於讀到的值。
  3. 更新帳號：條件是 Postgres 的 `revision` 等於呼叫端讀到的值（E21-D027）。內容沒變不增加 `revision`、不寫 etcd（E10-D034）。
  4. 刪除 session（W5）：先把最後的 status 寫進 `session_records` 並關閉那一列（DECISIONS E10-D031），再以一個 txn 刪 spec 與 status，條件是兩者的 `mod_revision` 都等於讀到的值，而讀到的 status 是 terminal。Postgres 不可用則不刪，立即刪除回 503 `storage_unavailable`（E10-D080）。沒有對應列則不刪（E10-D081）。只有 status 時，txn 只刪那一個 status key（E10-D082）。最後的 status 是 etcd 裡那份 `statev1.SessionStatus` 的 proto bytes，存在 `final_status`；W5 與立即刪除（E10-D084）都寫，之後較新的 status 取代較舊的。`GET /session-records` 以 `final` 回傳，舊列沒有這個值就省略（E10-D117）。`GET /session-records?api_id=` 只回 spec 引用了這個帳號的紀錄，含已刪除的 session；`api_ids` 在建立時寫入，migration `0012` 從 `spec_bytes` 回填（E21-D069–E21-D072）。
  5. 刪除帳號是軟刪除：Postgres 設 `deleted_at` 並把 `revision` 加 1，條件是 `revision` 等於讀到的值；仍被非 terminal 的 spec 引用時不刪（DECISIONS E10-D011）。etcd 副本在同一輪刪掉（E21-D024）。
  6. 退役 instance（§3.7）：txn 的條件是該 instance 的 `AgentRecord` `version == 0`，成立才 put `/retired/{inst}`。條件不成立回 409 `conflict`。然後寫 Postgres `retired_instances`；etcd 已寫而 Postgres 失敗回 503 `storage_unavailable`，重試即可。region 不可用回 503 `region_unavailable`。

  建立帳號只把憑證以帳號金鑰做成 AEAD，不封 sealbox、不寫 etcd（E21-D052）。建立 session，以及更新已經有副本的帳號時，API 以該 TD instance 的公鑰、經 `internal/platform/sealbox` 封裝憑證，`api_id` 與 `kind` 一起封進去（DECISIONS E06-D013、E10-D062、E21-D005）。`credentials` 建立時必填，缺少回 400；更新省略則保留原密文。`key_type` 必須在該種類的 `key_types` 內，passphrase 依種類必須有或不能有，key 與 secret 不可為空，違反回 400，錯誤只說欄位，不向交易所驗證（E10-D064）。帳號請求帶 `td_instance` 回 400，不默默忽略（E21-D052）。session 的 `AccountDecl.td_instance` 必須在 topology、平面是 td，否則回 400（E10-D065、E21-D005）。需要封給該 instance 而沒有可用公鑰時回 409 `td_pubkey_unavailable`，detail 帶 instance 名稱，不寫副本也不寫 spec（E21-D039、E21-D051）。公鑰只來自 etcd `/td/{inst}/pubkey`；沒有這個 key，或值解析失敗，都視同沒有公鑰（E21-D035、E21-D040、E21-D064）。API 設定裡出現 `td_keys` 就拒絕載入。`name` 依副本 best-effort 不重複，同名回 409（E10-D066）。讀取不回傳明文、密文或指紋（E10-D063）。

  **帳號（E21-03b，#526；E21-06a，#533；DECISIONS E21-D021–E21-D031、E21-D047–E21-D055）。**
  - 帳號的權威在 Postgres。`credentials` 是帳號金鑰對 `AccountCredentials` proto 的 AEAD。`account_replicas.sealed_credentials` 是寫進 etcd 的 sealbox，依 `(td_instance, api_id)` 各存一份（E21-D028、E21-D048）。兩者都不回傳。
  - 建立帳號不指定 TD instance，也不寫 etcd（E21-D052）。Postgres 不可用回 503 `storage_unavailable`。建立 session 時，若 spec 引用的 `(td_instance, api_id)` 還沒有副本就先寫 Postgres 再投影到 etcd（E21-D005）。該 region 不可用時回 503，副本與 spec 都不寫（E21-D029、E21-D051）。沒有可用公鑰回 409 `td_pubkey_unavailable`，同樣不寫（E21-D051）。Postgres 已 commit 而 etcd 失敗回 503 `region_unavailable`，reconcile 補投影。
  - `api_id` 在 1 到 2⁵³−1 隨機抽出，撞上主鍵就換一個，最多 5 次，不掃描 region 副本（E21-D030）。
  - `exch_account_uid` 建立時必填，去掉前後空白後 1 到 64 字元，之後不能改（E21-D025、E21-D031）。`exchange` 由 kind 的 registry 推出，不另存。
  - `name` 在未軟刪除的列之中由 partial unique index 保證唯一（E21-D023）。
  - 讀取走 Postgres。`include_deleted` 為 true 才列出或取得已軟刪除的帳號。region 不可用仍回帳號，並標在 `freshness`（E21-D029）。`referenced_by` 仍來自可用 region 的 session spec。
  - 既有 reconcile 迴圈把每一列 `account_replicas` 投影進 etcd。已軟刪除的帳號立刻刪掉 etcd 副本與 Postgres 副本列，不等 `td_replica_grace`（E21-D022、E21-D024、E21-D060）。還沒刪除的帳號，要等該 `(td_instance, api_id)` 不再被非 terminal session 引用，而且距最後一個 `session_records.ended_at`（沒有則用副本列的 `created_at`）超過 `td_replica_grace`，才先刪 etcd 再刪副本列（E21-D056、E21-D057）。中途失敗由下一輪重試。etcd 有帳號而沒有對應副本列時只記 warn、不刪，即使 `accounts` 還有那一列（E21-D021、E21-D055）。
  - `revision` 是 Postgres 的 CAS 序號，從 1 起，不是 etcd 的 `mod_revision`（E21-D027）。`api.v1` 在 E21-03b 是 2.3.0，E21-04 加到 2.4.0（`td_pubkey_unavailable`，E21-D039），E21-06a 在原地升到 3.0.0（E21-D052）。E21-07 加到 3.1.0（`GET /scopes`，E21-D068）。E21-08 加到 3.2.0（`/session-records?api_id=`，E21-D072）。E21-09 加到 3.3.0（session 紀錄的 `sts_retired_at`，E21-D083）。
  **E21-06a 已實作（DECISIONS E21-D047–E21-D055，#533）。E21-06b 已實作（DECISIONS E21-D056–E21-D062，#534）。E21-06c 已實作（DECISIONS E21-D064–E21-D065，#535）。**
  - 建立帳號不指定 TD instance，也不在建立時寫 etcd。`Account` 的請求與回應沒有 `td_instance`，也沒有 `region`（E21-D052、E21-D054）。
  - `/td/{inst}/account/{api_id}` 仍是投影。建立 session 時，若 `(td_instance, api_id)` 還沒有副本就寫入；已有且仍是目前公鑰封的就沿用原密文。grace 期間的新 session 也沿用，計時取消（E21-D059）。
  - 帳號封裝的 TOFU 沿用 E21-04（#516，E21-D035–E21-D040、E21-D064）：公鑰只來自 etcd，沒有設定檔 fallback；第一次看到記下指紋；指紋改變就告警並重封。目標 instance 沒有可用公鑰時，建立 session 回 409 `td_pubkey_unavailable`，不寫副本也不寫 spec（E21-D051）。
  - 帳號更新改寫所有現存副本；憑證有變就重封，只有名稱或設定變時沿用原 sealbox、仍覆寫 etcd 的 proto。刪除帳號是在 Postgres 標 `deleted_at`，同一輪刪掉該帳號的全部 etcd 副本；reconcile 接著刪副本列，不等 grace（E21-D060）。還沒刪除的帳號，副本在該 instance 已經沒有非 terminal 的 session 引用、而且距最後結束超過 `td_replica_grace` 之後才刪（E21-D056）。grace 期間新 session 沿用現有 sealbox，不重新封裝（E21-D059）。API 設定不再有 `td_keys`（E21-D064）。

  API 的寫入只走 `state.APIWriter`，不經 `Term`：put 只限 STS instance 的 `spec/` 與 TD instance 的 `account/`，`status/` 只能刪。etcd RBAC 擋不住 `api` put status（§3.1），擋的是這一層（DECISIONS E10-D042）。

  條件不成立就回 409，由呼叫端重新讀取；結束 session 由伺服器端重試，不回 409（DECISIONS E10-D037）。etcd 連不上或逾時回 503（`region_unavailable`），這時寫入可能已經生效（DECISIONS E10-D042）。

  `session_id` 以亂數抽出，寫入前查 API 在可用 region 的副本（DECISIONS E10-D007、E10-D042）：
  - 任何 key 帶著這個 `session_id` 就換一個：spec，以及沒有 spec 的 status、`SessionDemand`、需求項目、ack。
  - 抽到佔用的 id 與第 1 條失敗都算一次，最多 5 次。
  - 要寫入的 region 不可用時直接回 503，不寫。

  `api_id` 以亂數抽出 1 到 2⁵³−1，唯一性是 Postgres 主鍵，不掃描 region 副本（DECISIONS E10-D008、E21-D002、E21-D030）。主鍵衝突與抽號失敗都算一次，最多 5 次。建立帳號不寫 TD。建立 session 時要寫入的 TD region 不可用，回 503，不寫副本、也不寫 spec。

  建立可帶 `Idempotency-Key`，同 key 同 body 回同一個 session，同 key 不同 body 回 409，保留 24 小時（DECISIONS E10-D068）。`pending` 超過 2 分鐘且 etcd 沒有對應 spec 就標 `abandoned`，之後 spec 的 `create_revision` 與雜湊對上則改回同一列 `created`（DECISIONS E10-D069）。etcd 與 `session_records` 之間由每個副本的 reconcile 收斂：每 30 秒全量比對，mirror 有變動時也跑，寫入一律有條件的 upsert，不選主（DECISIONS E10-D031、E10-D070）。雜湊不同只記 error log 與計數器，不覆蓋任何一邊，只同步 `desired_state` 與 terminal 結局（DECISIONS E10-D071）。etcd 有 spec 而 Postgres 沒有列時只告警、不補列（DECISIONS E10-D072，修改 E10-D031）。W5 也在這個迴圈裡（E10-D083）。重刪時，有 spec 的要 `create_revision` 等於那一列記下的值，才是那一列的 session；沒有 spec 的 status 另以自己的 `mod_revision` 刪（DECISIONS E10-D042、E10-D082）。id 會重用（E10-D007）。

### 3.3 需求與 STS 的指派

需求項目與 STS 的指派都由 controller 寫，是宣告式的：不綁 etcd lease，存在的理由是「controller 決定它應該存在」，和 controller 活著與否無關（DECISIONS E09-D001、E09-D007）。

- **N1 由 session spec 推導。** 每個非 terminal 的 session，controller 寫：
  - 一個 `SessionDemand`，在 STS 的 cluster；
  - 每個 feed、每個 selector 一個 MD 的 `DemandEntry`，在 `FeedDecl.md_instance`、`SelectorDecl.md_instance` 的 cluster；feed 有 `source` 時，把 spec 裡那一份 `SourceDecl` 原樣抄進 `DemandEntry.source`（草案，DECISIONS E24-D003）；
  - 每個帳號一個 TD 的 `DemandEntry`，在 `AccountDecl.td_instance` 的 cluster。

  需求只來自 spec，一期沒有執行中加減訂閱的介面（DECISIONS E09-D003）。spec 只有 `desired_state` 可以改；其他欄位改了，controller 不重新推導（DECISIONS E13-D003）。`SessionDemand` 已存在且 spec 的 revision 與其 `spec_revision` 不同時，以 etcd 裡現有的需求項目為準：不新增、不刪除，只記一次 log，不以 `invalid_spec` 結束（DECISIONS E13-D022）。只在推導出的值和 etcd 裡的不同時才寫，比較時不看 `SessionDemand.updated_at_ns` 與 `DemandEntry.spec_revision`（DECISIONS E13-D008、E13-D023）。尚無 `SessionDemand` 而 spec 的 `desired_state` 已是 `ENDED`：什麼都不寫（DECISIONS E13-D026）。

  spec 不合法（`md_instance`、`td_instance` 不在 topology 裡，或在 topology 裡但部署 JSON 的 `planes` 不是該平面；同一個 spec 有重複的 feed、selector 名稱、帳號或 source 名稱；feed 的 `source` 不在 `sources` 裡）：只寫一筆 `desired = ENDED`、`end_reason = invalid_spec` 的 `SessionDemand`，不寫需求項目（DECISIONS E13-D004、E13-D027）。尚無 `SessionDemand`、而 feed、selector 或帳號指到已退役的 MD 或 TD（§3.7）：同樣只寫 `invalid_spec`，不寫需求項目。已有指派的不因 provider 退役改判 `invalid_spec`。
- **N2 STS 的指派一開始就發。** `desired` 是 `RUNNING`，`start` 是 false：策略的 rootfs 就緒後 STS agent spawn 並送 `Init`，拉取中 phase 維持 `PENDING`（E09-D058）。`OnInit` 和需求的建立並行（DECISIONS E01-D007）。`bindings` 在推導時就列出每個項目的目標與提供的 instance；ack 的狀態隨後抄進去，還沒有 ack 時不填（DECISIONS E13-D024）。全部 `READY` 時把 `start` 設成 true，STS agent 才送 `Start`。過舊 region 的 `READY` 不算（DECISIONS E13-D032）：`bindings` 仍抄上那個 ack，但不因此放行 `start`。provider 的 region 尚未完成首次同步時，`bindings` 保留 etcd 裡現有的 status，不清成空值（DECISIONS E13-D037）。`start` 一旦是 true 就不改回 false；之後的 ack 變化照樣更新 `bindings`，直到 `desired` 變成 `ENDED`。`ENDED` 之後不再抄 ack（DECISIONS E13-D030）。STS agent 把 `bindings` 轉成 `stsctl.Bindings` 送給 worker（§6.1）。需求項目與 `SessionDemand` 同一輪各自進該 region 的佇列，不保證跨 region 的先後（DECISIONS E13-D025）。
- **N3 controller 結束 session 的方式是把 `desired` 改成 `ENDED`，並寫明 `end_reason`：** `ended_by_spec`（spec 的 `desired_state` 改成 `ENDED`，或 spec 在 terminal 之前被刪掉，DECISIONS E13-D003）、`deps_failed`（收到 nack，§3.5）、`deps_timeout`（`start` 之前，現在超過 `issued_at_ns + deps_timeout_s`；`deps_timeout_s` 是 0 時取 60 秒）、`invalid_spec`（N1）、`instance_retired`（該 STS instance 的 `/retired/{inst}` 在，§3.7；derive 寫它，指派已經是 `ENDED` 就留第一次的原因，gate 把它留著，跟 `invalid_spec` 一樣）。`issued_at_ns` 在第一次寫指派時填，之後不改，controller 換手也不重新計時（DECISIONS E13-D002）。`desired` 變成 `ENDED` 之後不再改回 `RUNNING`，`end_reason` 保留第一次寫下的值，之後 ack 恢復或 spec 改回都不理會（DECISIONS E13-D028）。同一輪多個原因時 `ended_by_spec` > `deps_failed` > `deps_timeout`（DECISIONS E13-D029）。`deps_timeout` 的期限到了就跑一輪 reconcile，不等 60 秒全量（DECISIONS E13-D031）。STS agent 停掉 worker，寫入 terminal 的 `SessionStatus`。`SessionStatus` 只有 STS agent 寫（W1）：worker 自己結束、重啟次數用完、volume 超量（DECISIONS E09-D004、E08-D003）這些 terminal 也由它判定。寫下 terminal 的那一次，若當下 `SessionDemand` 還在，把它的 `bindings` 裡 `REJECTED` 與 `DEAD` 的項目各寫成一個 `Condition`：`type` 是 `dependency`，`status` 是 false，`reason` 是 ack 的 reason，`message` 是四個以單一空白分開的 token：`feed`、`account` 或 `selector`，然後是 feed key、十進位 `api_id` 或 selector 名稱，然後是 provider instance，最後是 `rejected` 或 `dead`（DECISIONS E10-D093、E10-D014）。`end_reason` 是 `deps_timeout` 時，不是 `READY` 的其他項目也各寫一個，最後一個 token 是 `pending`，`reason` 是 ack 的 reason，沒有 ack 的寫 `no_ack`（DECISIONS E06-D043）。`SessionDemand` 已經不在就不寫，不用先前記得的指派。API 把 `feed` 與 `account` 還原成 `Dependency`；`selector` 留在 status 上。
- **N4 刪除的順序。** controller 看到 `SessionStatus` 進入 terminal，且 `WorkerStatus` 確認 session worker 已經消失之後（`/sts/{inst}/worker/{h}` 不存在，`h = WorkerHash("sts/<session_id>")`，DECISIONS E13-D009），才刪掉這個 session 的 MD、TD 需求項目。STS 的 `AgentRecord` 不在時照最後的值：key 還在就一直等，不把 agent 不在當成 worker 已經消失。例外是 §3.7：`/retired/{inst}` 在，而且這個 STS 的 region 已同步且不過舊，就同時當成 status 已 terminal、worker 已消失，再依同樣的順序刪。刪完要在 view 裡確認這些需求項目已不存在，才刪 `SessionDemand`；任一 provider region 過舊時 `SessionDemand` 跟著等，讓這個順序跨 region 成立（DECISIONS E13-D033）。STS 的 region 過舊時，那裡的 session 整段都等（W9、E13-D006）。controller 只刪需求項目與 `SessionDemand`，不刪 spec、`SessionStatus`、ack、`WorkerStatus`（DECISIONS E13-D035、W1）。平台不替策略撤單（DECISIONS E06-D002）。`SessionDemand` 不見了，STS agent 一律當成 `ENDED`。
- **N5 孤兒靠比對回收。** controller 每次當選、每次全量 resync（預設 60 秒，部署設定，DECISIONS E13-D010），都比對「應該存在的」與「實際存在的」。需求的 key 只帶 `session_id`，須查所有 STS instance。只有所有 STS region 都已同步且不過舊、確定沒有任何 instance 有這個 session 時，才當孤兒刪除（DECISIONS E13-D034）：任一 instance 的 view 裡有這筆 session（spec、status 或 `SessionDemand`）就不是孤兒；解不開的 spec、status 或 `SessionDemand` 也不當成沒有（E13-D021）。session 已經 terminal 的項目依 N4 刪，不等全量。過舊的 region 不做減法（W9）。
- **N6 controller 停機或輪換時，需求與指派原樣保留。** 新 leader 先 relist 再比對，只改有差異的項目，不先全部刪掉再重建。萬一刪掉又馬上加回，MD、TD 的 linger 會吸收（DECISIONS E09-D005）。
- **N7 provider 只讀。** MD、TD agent 不寫需求項目；STS agent 不寫 `SessionDemand`。
- **STS agent 只照指派 spawn（DECISIONS E09-D016）。** 有指派而且 `desired` 是 `RUNNING` 才 spawn；spec 只用來組 `InitPayload`。沒有 spec，或 spec 解不開：不 spawn、不寫 status，只記 log，等 spec 出現（E09-D044）。已經是 `DONE` 或 `FAILED` 的不再 spawn，即使指派還在（E09-D045）。自己 instance 上同一個 `api_id` 的 `algo_ids` 有交集時，`issued_at_ns` 較晚的不 spawn，以 `FAILED`、`algo_conflict` 結束（E09-D017）；`algo_conflict` 同樣不回頭（E09-D045）。spawn 的 hash 是整份 spec 的編碼；`observed_generation` 是該 spec 的 `mod_revision`。spec 不應改（E13-D022），改了就換 incarnation 並記 log（E09-D047）。
- **`SessionStatus.phase`（DECISIONS E09-D021、E09-D046）。** 有指派未 spawn 是 `PENDING`。骨架的 `Initializing` 與 `Initialized` 是 `WAITING`（`Init` 已送、`Start` 還沒送）。`Starting` 是 `STARTING`。`RUNNING` 要等 worker 的 `Stage(running)`，不看 `Done(START, ok)`。已送 `Stop` 是 `STOPPING`；退避中是 `RESTARTING`。shim 消失且沒有結束紀錄是 `FAILED`、`shim_lost`，不重啟（E09-D070）。rootfs、所有 inputs 就緒且 volume 已建立才進計畫，期間 phase 維持 `PENDING`。暫時拉不到時 phase 維持 `PENDING`、照原退避重試、不放棄，並寫 `artifact_pull` condition（E12-D067、E12-D068）；永久的 artifact 錯誤以 `FAILED` 結束、不 spawn，reason 是 artifact 的 reason，不寫這個 condition（E09-D058、E09-D074、E12-D068）。volume 超過上限時以一般 Stop 停下（有 grace、`OnStop` 照跑），phase `FAILED`、reason `volume_over_limit`，不重啟（E09-D076）。terminal 只有 `DONE` 與 `FAILED`。`end_reason` 為 `ended_by_spec` 且 worker 正常結束（或尚未 spawn）是 `DONE`；`deps_failed`、`deps_timeout`、`invalid_spec` 是 `FAILED`，reason 即 `end_reason`，尚未 spawn 也一樣（E09-D063）。worker 的 outcome 是 `DONE` 時是 `DONE`，不重啟。`FAILED`、`INIT_FAILED` 是 `FAILED`，reason 用 worker 給的，不重啟（E09-D019、E09-D064）。`CRASHED`、`HUNG` 與不是 agent 要求的 signal，在 `ON_FAILURE`（`UNSPECIFIED` 也算）下重啟：退避期間 phase 是 `RESTARTING`，reason 是上次結束的原因；worker 結束之後、重啟策略判斷這個 incarnation 之前是 `STOPPING`，不寫 terminal（E09-D095）；退避用骨架的 `Ended.Restarts`，1 秒起、上限 60 秒，可改（E09-D019、E09-D071）。`window_s` 內重啟超過 `max_restarts` 次以 `FAILED`、`restart_limit` 結束，計數在這個 agent 進程的記憶體，輪換後從 0 起（E09-D069）。`restart_count` 是這個 agent 進程重啟這個 session 的累計次數，同樣在輪換後從 0 起；被 `restart_limit` 擋下的那一次不算（E12-D076）。沒有 `Beat` 超過門檻則直接 SIGKILL，不送 `Stop`；shim 的 `ExitInfo` 照實記 signal，`SessionStatus` 把它當成 `HUNG`、`no_beat`（E09-D066、E09-D067、E09-D068）。其他 terminal 是 `FAILED`，`reason` 寫原因。只在 phase、`reason` 或 `artifact_pull` condition 改變時寫（E12-D068）。

### 3.4 MD 的推導與 refcount

- **owner** 只有 `{session_id}/{entry}`（需求項目）。沒有常駐訂閱；要保持行情或 tape，跑一個 tape keeper 策略（DECISIONS E04-D004）。
- **推導：** feed key 是 `topic.UniversalTicker`。MD agent 從 ticker 的 venue 與 topic 決定的 route 選 `md/<venue>/<route>/<n>`，把 feed 放進那個 worker。它不查 SYM，也不組 atom。conn worker 載入該 venue 的活躍表，用 `Market.Atom` 推出 atom，跟目前的訂閱做 diff。不在活躍表或不是 `TRADABLE` 的不訂（`EXPIRED`、`DELISTED` 不在活躍表）。adapter 是純函數，不查 SYM。selector 的成員從已載入的表裡挑，仍是後續。selector 的狀態（universe、epoch、置中點）存在 `/md/{inst}/selector/{spec_hash}`，規格相同的 selector 只算一份。
- **feed 的 owner 是集合，不是計數。**
  - 新的 atom 放進同一個 `(venue, route)` 下還有空間、n 最小的連線；都滿了才開 n+1（容量由 adapter 宣告，DECISIONS E04-D003）。共用同一個 channel 的 feed 是同一個 atom，只佔一份額度，放在同一條連線。有黏性，記在 `/md/{inst}/placement/`，推給 conn worker 的是 `topic.UniversalTicker`。不整併。
  - 最後一個 owner 離開：linger 之後才從 desired 移除。worker 再退訂已經沒有 feed 的 atom。
- **連線在最後一筆 feed 的 linger 結束時就送 `Stop`**，沒有另外的 linger（DECISIONS E09-D005）。linger 預設 5 秒，是 MD instance 的部署設定。
- **重啟：** list ＋ watch 讀回全部 owner、selector 狀態與 placement，再 reconcile。worker 自己從活躍表推出目前該訂的 atom。

TD 的對應（DECISIONS E09-D001）：每個 `api_id` 一個 owner 集合，refcount 是它的大小。0→1 時 spawn account worker；1→0 時 linger 之後才送 `Stop`。account worker 存在與否就等於「這個帳號可以交易」，沒有另外的交易層開關。

### 3.5 ack／nack

每個需求項目，provider 寫一個對應的 `EntryStatus`，不綁 lease（W7）。key 的狀態對應 ack／nack／沉默：

| key | 意思 | controller 怎麼處理 |
|---|---|---|
| 存在，`READY` | ack：資源正常 | 全部 `READY` 時放行 `start`（§3.3 N2）。過舊 region 的 `READY` 不放行；`bindings` 仍抄（E13-D032） |
| 存在，`PENDING` | 還在建立 | 繼續等；`start` 之前超過 `deps_timeout_s` 就以 `deps_timeout` 結束 session |
| 存在，`REJECTED` | 這個項目不可能成立（venue 沒有這個 topic、商品不存在、帳號不存在、algo_id 與同帳號其他 session 衝突） | 以 `deps_failed` 結束 session（§3.3 N3） |
| 存在，`DEAD` | nack：provider 放棄這筆仍被需要的需求（下面） | 以 `deps_failed` 結束 session。看到一次就結束，不改回 `RUNNING` |
| 不存在 | 不知道：provider 還沒處理這個項目 | 維持現狀；`start` 之前照常計 `deps_timeout_s` |

provider 的 `AgentRecord` 不在時，上表的值是它最後寫下的狀態：agent 可能只是在輪換，worker 照跑。controller 照值處理，不把「agent 不在」當成 nack，也不因此改變 session。沒有對應需求項目的 ack（N4 刪掉需求之後，provider 不在、還沒刪的）controller 不理會。

- feed 的 `READY`：RUNNING 的 conn worker 在 `Report` 裡把這筆 feed 標成 `SUBSCRIBED`，也就是它所在的 channel 已被交易所 ack。不在活躍表，或這條 route 訂不了，worker 標成 `REJECTED`，agent 照寫。在表上但不是 `TRADABLE` 維持 `PENDING`。
- selector 的 `READY`：已算出 universe，且每個成員的 atom 都已 ack。
- 帳號的 `READY`：account worker RUNNING、私有連線已建立、recon 完成。

**`DEAD` 只在放棄重拉時寫（P6）。** `WorkerStatus.phase` 本身不結束 session。provider 把一條 worker 翻成它上面每一筆需求的 `EntryStatus`：

- `BACKOFF`（進程已結束，還要再拉）：那些需求寫成 `PENDING`。已經 `Start` 的 session 繼續跑。
- `LOST`（shim 不見，沒有這次的結束紀錄）：維持最後一次寫下的狀態。
- `EXITED`，這條 worker 仍被需要，而且 Policy 決定不再拉：寫 `DEAD`。
- 需求已經不在而進程是 `EXITED`：正常停掉。刪 `WorkerStatus`，不寫 `DEAD`。

同一個進程裡 websocket 自己重連（MD 的 `conn_epoch`、TD 的 `DEGRADED`），worker 還在，不是 `DEAD`。TD 的 ack 維持 `READY`（E06-D003）。md conn worker 的 NATS 斷線寫進 `WorkerStatus.conditions`（type `bus_disconnected`），不改這份 ack。`READY` 仍是交易所把 feed ack 成 `SUBSCRIBED`（E12-D063）。

controller watch 這些 key，依上表決定 session 的去留，並把每個項目的 `EntryStatus` 抄進 `SessionDemand.bindings`。`desired` 已經是 `ENDED` 之後不再抄（E13-D030）。STS agent 不讀 ack，只讀自己的 `SessionDemand`：`start` 變成 true 時送 `Start`，`bindings` 變化時以 `stsctl.Bindings` 轉送給 session worker（§6.1）。

### 3.6 值

session 的宣告在 `mftiko.session.v1`，三份契約共用（DECISIONS E00-D007）；其餘 etcd 的值在 `mftiko.state.v1`。

```proto
// file: mftiko/session/v1/session.proto
syntax = "proto3";

package mftiko.session.v1;

import "mftiko/session/v1/selector.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1;sessionv1";

// session 的宣告：使用者經 API server 寫進 etcd（§3.1）；controller 依它推導需求，STS agent 依它起 worker，策略在
// InitPayload 拿到自己宣告的那一份（§6.1）。歸 STS 擁有；state.v1、stsctl.v1 與 API 的契約都 import 它（DECISIONS E00-D007）。
// 商品在這裡寫 UniversalTicker，不寫 UID（E02-D003）。ticker 解成 UID 發生在這份 spec 載入時，不在這份宣告裡。

message SessionSpec {
  string name = 1;
  map<string, string> labels = 2;
  DesiredState desired_state = 3;
  StrategyRef strategy = 4;
  bytes params = 5; // 策略自己的參數，平台不解讀
  repeated FeedDecl feeds = 6;
  repeated SelectorDecl selectors = 7;
  repeated AccountDecl accounts = 8;
  RestartPolicy restart = 9; // 語意見 DECISIONS E08-D003
  uint32 deps_timeout_s = 10; // 從 SessionDemand.issued_at_ns 起算。0 = 60 秒（E13-D002）
  uint32 start_timeout_s = 11;
  Limits limits = 12;
  repeated InputDecl inputs = 13; // 資料 artifact（DECISIONS E09-D004）
  // MD 事件在 buffer 裡的最長壽命，以 envelope 的 md_ts_ns 計（E08-D003）。0 = STS 的預設值。
  // 跨 region 的 session 要比 WAN 延遲大。
  uint32 recv_window_ms = 14;
  // Stop 的 grace（E09-D018、E09-D062）。0 = STS 部署設定的預設，10 秒。
  uint32 grace_ms = 16;
  EventLog event_log = 17; // 策略事件紀錄（E20-D007）；省略就是關閉
}

// 策略事件紀錄：SDK 把交給策略的輸入與策略的輸出寫進 session volume 的 eventlog/（E20-D006、PROTOCOL §12）。
// 檔案算在 limits.volume_mb 裡；keep_mb 要比 volume_mb 小，留空間給策略自己的檔案。
message EventLog {
  bool enabled = 1; // 預設關閉。關閉時 SDK 不配置、不寫檔
  uint32 keep_mb = 2; // 保留上限，超過就刪最舊的檔；0 = SDK 的預設，256 MiB
}

// 唯讀注入的資料 artifact，解到 $MFTIKO_INPUT_DIR/<name>/（§8.4）。
message InputDecl {
  string name = 1;       // 目錄名，^[a-z0-9][a-z0-9_-]{0,63}$，同一個 spec 內唯一
  string digest = 2;     // 資料 artifact 的 OCI manifest digest（"sha256:…"）
  string repository = 3; // 拉取用的 OCI repository
}

enum DesiredState {
  DESIRED_STATE_UNSPECIFIED = 0;
  DESIRED_STATE_RUNNING = 1;
  DESIRED_STATE_ENDED = 2;
}

message StrategyRef {
  string name = 1;
  string code = 2;       // 策略 artifact 的 OCI image digest（"sha256:…"），session 生命週期內不變
  string repository = 3; // 拉取用的 OCI repository
}

// 人寫的規格。feed key 裡是 UniversalTicker，不是 UID（E02-D003）。
// ticker 解成 UID 發生在 spec 載入時（sym.GetRequest），不在這份宣告裡。
message FeedDecl {
  string feed = 1;        // 正規 feed key（<topic>.<UniversalTicker>）。載入邊界才解成 UID
  string md_instance = 2; // API 驗證後填入
}

message AccountDecl {
  string name = 1;
  int64 api_id = 2;
  string td_instance = 3;
  // 這個 session 在這個帳號上可以使用的 algo_id，每個 1–1023（E06-D002）。
  // 同一個帳號上不可與其他非 terminal 的 session 重疊：STS agent 檢查它自己的 session，跨 instance 的由使用者保證（E06-D016）。
  repeated uint32 algo_ids = 4;
}

message RestartPolicy {
  RestartMode mode = 1;
  uint32 max_restarts = 2;
  uint32 window_s = 3;
}

enum RestartMode {
  RESTART_MODE_UNSPECIFIED = 0;
  RESTART_MODE_NEVER = 1;
  RESTART_MODE_ON_FAILURE = 2;
}

message Limits {
  uint32 memory_mb = 1;
  uint32 gomaxprocs = 2;
  uint32 volume_mb = 3; // session volume 的上限（E09-D004）；0 = STS 的預設值。超過就以 FAILED 結束（volume_over_limit）
  uint32 hook_timeout_s = 4; // 單一 hook 的硬上限（E08-D003）；0 = STS 的預設值。超過判定 HUNG
}
```

```proto
// file: mftiko/session/v1/selector.proto
syntax = "proto3";

package mftiko.session.v1;

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1;sessionv1";

// selector 的宣告。形狀在 E5 定（#7、#208），這份檔案留在草案清單，session.proto 定案時不跟著凍結（DECISIONS E09-D091）。

message SelectorDecl {
  string name = 1;
  string md_instance = 2;
  string venue = 3;
  string underlying = 4;
  repeated string topics = 5;
  oneof kind {
    OptionChain option_chain = 10;
    RollingFuture rolling_future = 11;
  }
}

message OptionChain {
  string ref_feed = 1;
  uint32 nearest_expiries = 2;
  uint32 min_tte_s = 3;
  uint32 atm_strikes = 4;
  repeated string sides = 5; // "C"、"P"
  uint32 recenter_strikes = 6;
  uint32 recenter_min_dwell_s = 7;
}

message RollingFuture {
  string tenor = 1; // weekly | monthly | quarterly
  uint32 roll_before_s = 2;
}
```

```proto
// file: mftiko/state/v1/state.proto
syntax = "proto3";

package mftiko.state.v1;

import "mftiko/common/v1/common.proto";
import "mftiko/session/v1/selector.proto";
import "mftiko/session/v1/session.proto";
import "mftiko/state/v1/selector.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1;statev1";

// ---------- 帳號的宣告（API server 寫）----------

message Account {
  string name = 1;
  // 帳號種類（DECISIONS E03-D001），不是 venue：BinancePM 可以交易 Binance、BinanceUM、BinanceCM 的商品。
  // 兩個 enum 的名稱可能相同（帳號種類 BinanceUM 交易 venue BinanceUM），不可互查。
  string kind = 2;
  bytes sealed_credentials = 3; // AccountCredentials 以 TD instance 的公鑰封裝（E06-D013、§3.6）；etcd 裡不放明文。API 投影時以 /td/{inst}/pubkey 封（E21-D004、E21-D005）
  AccountSettings settings = 4;
  bool enabled = 5;
  AccountWorker worker = 6; // 這個帳號的 TD 實作（E24-D023）。不設就是內建的
}

// 一個宣告的 TD 實作（PROTOCOL §14.1）。API 把交易員寫的 ref 解析成 digest 才寫進來。
message AccountWorker {
  string repository = 1; // 拉取用的 OCI repository，含 host
  string code = 2;       // OCI image digest（"sha256:…"）
  bytes params = 3;      // 作者自己的設定，JSON 物件，平台不解讀。明文，不放憑證
}

// sealed_credentials 封裝前的明文（E06-D013）。只在封裝工具、API server 與 TD agent 的記憶體裡；不進 etcd、不進 log。
// api_id 與 kind 一起封進去，解開之後與帳號的 key、宣告比對：一個帳號的密文搬到另一個帳號底下就解不出來用。
message AccountCredentials {
  int64 api_id = 1;
  string kind = 2;
  string key_type = 3; // hmac | ed25519
  string key = 4;
  string secret = 5; // HMAC secret，或 PEM 編碼的 ed25519 私鑰
  string passphrase = 6; // OKX
}

message AccountSettings {
  uint32 cancel_on_disconnect_s = 1; // 0 = 關閉
  reserved 2, 3;
  reserved "backfill_interval_s", "backfill_requested_at_ns";
}

// ---------- STS agent 寫 ----------

enum Phase {
  PHASE_UNSPECIFIED = 0;
  PHASE_PENDING = 1;
  PHASE_WAITING = 2; // 等 ack
  PHASE_STARTING = 3;
  PHASE_RUNNING = 4;
  PHASE_STOPPING = 5;
  PHASE_RESTARTING = 6;
  PHASE_DONE = 7;
  PHASE_FAILED = 8;
}

message SessionStatus {
  int64 observed_generation = 1;
  Phase phase = 2;
  repeated mftiko.common.v1.Condition conditions = 3;
  uint32 incarnation = 4; // 顯示用；權威值在 /sts/{inst}/incarnation/{h}（PROTOCOL §3.2 W6）
  uint32 restart_count = 5;
  string reason = 6;
  mftiko.common.v1.ExitInfo last_exit = 7;
  int64 updated_at_ns = 8;
  StateSnapshot state_out = 9; // session terminal 之後 volume 的快照（E09-D004）；推送完成前不填
}

message StateSnapshot {
  string digest = 1;     // 資料 artifact 的 OCI manifest digest；新 session 以 InputDecl 引用
  string repository = 2;
  bool clean = 3;        // 最後一個 incarnation 的 ExitInfo.on_stop_completed
  uint32 incarnation = 4;
  int64 at_ns = 5;
  uint64 size_bytes = 6;
}

// ---------- controller 寫（不綁 lease，DECISIONS E09-D001、E09-D007）----------

// MD、TD 的需求項目（§3.3）。
message DemandEntry {
  oneof target {
    string feed = 1;
    mftiko.session.v1.SelectorDecl selector = 2;
    int64 api_id = 3;
  }
  int64 spec_revision = 10; // 推導自哪一版 session spec；只供除錯，可能來自另一個 cluster，不做比較
  repeated uint32 algo_ids = 11; // 只有帳號項目：同 AccountDecl.algo_ids。TD agent 不讀它（E06-D016）
}

// STS 的指派（§3.3）。STS agent 只跑有指派的 session。
message SessionDemand {
  mftiko.session.v1.DesiredState desired = 1; // RUNNING：spawn 並送 Init；ENDED：停掉 worker
  bool start = 2;           // 所有 MD、TD 需求都 READY，STS agent 可以送 Start（E01-D007）
  string end_reason = 3;    // desired 是 ENDED 時：ended_by_spec、deps_failed、deps_timeout、invalid_spec
  repeated Binding bindings = 4;
  int64 spec_revision = 5;  // 推導自哪一版 session spec；只供除錯
  int64 updated_at_ns = 6;
  int64 issued_at_ns = 7;   // 第一次寫這個指派的時間，之後不改；deps_timeout_s 從這裡起算（E13-D002）
}

// 一個需求項目目前的 ack，由 controller 從 provider 的 EntryStatus 抄來。
message Binding {
  oneof target {
    string feed = 1; // feed key。spec 載入時才把其中的 ticker 解成 UID（E02-D003）；這個欄位今天仍是字串
    string selector = 2; // SelectorDecl.name
    int64 api_id = 3;
  }
  string instance = 4;    // 提供這個資源的 MD 或 TD instance
  EntryStatus status = 5; // provider 沒有 ack（沉默）時不填
}

// ---------- provider agent 寫 ----------

enum EntryState {
  ENTRY_STATE_UNSPECIFIED = 0;
  ENTRY_STATE_PENDING = 1;
  ENTRY_STATE_READY = 2;
  ENTRY_STATE_REJECTED = 3;
  ENTRY_STATE_DEAD = 4;
}

// 不綁 lease（§3.2 W7）。provider 的 AgentRecord 不在時，是它最後寫下的狀態。
message EntryStatus {
  EntryState state = 1;
  string reason = 2;
  // feed：完整的 subject（md.v1.f.{inst}.{topic}.{ticker}，E04-D055）。NATS topic 用人讀的名字，不用 UID。selector：成員 subject 的前綴（md.v1.f.{inst}）；
  // 帳號：td.order.{td_instance}.{api_id}。由 provider 決定，訂閱端不自己組（PROTOCOL §7、DECISIONS E01-D006）。
  string subject = 3;
  mftiko.common.v1.WorkerRef worker = 4;
  Universe universe = 5; // 只有 selector
  int64 updated_at_ns = 6;
}

// ---------- agent 自己 ----------

// 綁在選主 session 的 lease 上（§3.2 W7）：存在就表示這個 instance 有活著的 agent。
message AgentRecord {
  string plane = 1;
  string instance = 2;
  int64 epoch = 3;
  string release = 4;
  int64 started_at_ns = 5;
  string host = 6;     // os.Hostname()，當選時寫入（E10-D092）。取不到則空字串。
  string work_dir = 7; // 該行程的 WORK_DIR（E10-D092）。controller 沒有 WORK_DIR，留空。
  string log_addr = 8; // STS 當選時寫入（E14-D002）。值是 -log-advertise，預設 <hostname>:7442。MD、TD、controller 留空。
}

// 不綁 lease（§3.2 W7）。階段或 conditions 改變時寫；worker 確定不在之後由 agent 刪除。
message WorkerStatus {
  mftiko.common.v1.WorkerRef worker = 1;
  string phase = 2; // STARTING | RUNNING | STOPPING | BACKOFF | EXITED | LOST
  string stage = 3; // worker 回報的生命週期階段
  string release = 4;
  string shim_release = 5;
  uint32 restarts = 6;
  int64 rss_bytes = 7; // 寫入當下的值，只是快照：階段或 conditions 改變時才寫（§3.2 W7）
  int64 started_at_ns = 8;
  mftiko.common.v1.ExitInfo last_exit = 9;
  // 通用條件，格式與 SessionStatus.conditions 相同。md conn worker 的 bus 是 type "bus_disconnected"：
  // status true 是斷線，false 是連著。沒有這條的 worker（TD、STS）不上報（E12-D063）。
  repeated mftiko.common.v1.Condition conditions = 10;
}

// ---------- MD agent 不能重新推導的狀態 ----------

message Placement {
  string conn = 1; // atom 所在的 conn worker key
}
```

```proto
// file: mftiko/state/v1/selector.proto
syntax = "proto3";

package mftiko.state.v1;

import "mftiko/session/v1/selector.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1;statev1";

// selector 的 ack 內容與 MD agent 的 selector 狀態。形狀在 E5 定（#7、#208），留在草案清單（DECISIONS E09-D091）。

message Universe {
  uint64 epoch = 1;
  repeated string members = 2; // 成員是商品。今天是 UniversalTicker；改成商品 UID 是後續（E02-D003）。selector 本身沒有 UID
  string current = 3;          // 只有 rolling_future。這是 selector，尚未定，不在 E02-D003 的範圍；selector 沒有 UID
  repeated string topics = 4;
}

message SelectorState {
  mftiko.session.v1.SelectorDecl spec = 1;
  uint64 epoch = 2;
  repeated string members = 3; // 同 Universe.members：商品。今天是 UniversalTicker
  string current = 4;           // 同 Universe.current：selector，尚未定，不在 E02-D003；selector 沒有 UID
  string center = 5; // 置中的 strike
  int64 center_at_ns = 6;
}
```

**sealed_credentials（E06-D013）。** 每個 TD instance 一對 X25519 金鑰；要供應交易所憑證給自訂 MD 的 MD instance 也有一對，規則相同（E24-D020），以下的 `td_instance` 欄位也放 MD instance 的名稱。私鑰是該 instance 主機上的檔案，權限 0600，路徑是部署設定。公鑰只來自 etcd `/td/{inst}/pubkey`，API 設定沒有 fallback（E21-D035、E21-D064）。API 把採用的那把公鑰的 SHA-256 記在 `td_pubkeys`（migration `0010`）；指紋改變就重封該 instance 未軟刪除的副本，不改 `revision` 與 `updated_at`（E21-D036、E21-D038、E21-D041）。API 在建立 session 與更新已有副本時以 `internal/platform/sealbox` 封裝（E10-D011、E10-D062、E21-D005）。`cmd/mftiko-seal` 仍用來重封。讀取不回傳明文、密文或指紋（E10-D063）。Postgres 的 `credentials` 是同一份 `AccountCredentials` proto、以帳號金鑰做的 AEAD；`account_replicas.sealed_credentials` 是這份 sealbox，一個 `(td_instance, api_id)` 一列，reconcile 原樣投影（E21-D028、E21-D048）。TD agent 只讀 etcd，不碰 Postgres。格式：

```
version (1 byte，目前是 1) | 收件公鑰的指紋 (8 bytes = SHA-256(公鑰) 的前 8 bytes) | NaCl sealed box（X25519、XSalsa20-Poly1305）
```

封進去的是 `AccountCredentials`。TD agent 解開之後比對 `api_id`（etcd key 上的）與 `kind`（`Account.kind`），不符就不用。解不開時需求 `REJECTED`，reason 是 `credentials_other_key`（指紋不是這個 instance 的，要用它的公鑰重封）、`credentials_unreadable`（空的、版本不認得、長度不足或內容損壞）或 `credentials_other_account`（解得開但封給別的帳號）。指紋只是標籤，不是驗證：竄改成本 instance 的指紋仍然解不開，算 `credentials_unreadable`。換 key 就是讓封給舊 key 的帳號全部重封。

### 3.7 instance 永久退役

P11 在此定案（E12-D033–E12-D037，#382）。沒有 `/retired/{inst}` 時，MD、TD 與 controller 的行為與這一節之前相同。

**宣告。** `mftiko instance retire <inst>` 經 API `POST /instances/{name}/retire`。不從部署設定宣告退役。只接受 plane 是 `sts`、`md`、`td` 的 instance；不在 topology，或是 controller，回 404。該 instance 的 home region 不可用回 503 `region_unavailable`。

成立的條件是該 instance 的 `AgentRecord` key 的 `version == 0`。同一個 txn 在條件成立時 put `/retired/{inst}`。值是 instance 名稱的 UTF-8，沒有新的 proto。key 在該 instance 的 home region，不在 `/{plane}/{inst}/` 底下，所以清前綴不會刪到它。條件不成立回 409 `conflict`，detail 是 `agent record is present`，不寫 etcd，也不寫 Postgres。agent 不在時重複呼叫回 204。

etcd 寫成功之後才 `INSERT INTO retired_instances ... ON CONFLICT DO NOTHING`。列是 `instance`、`plane`、`region`、`retired_by`（認證過的 API 使用者）、`retired_at`。執行中的列不刪。etcd 已寫而 Postgres 失敗回 503 `storage_unavailable`，再呼叫一次即可補列；marker 已經擋住註冊。API 不刪這個 key。

**STS。** controller 看到 `/retired/{inst}`，且該 STS 的 region 已同步且不過舊，就把這個 instance 上尚未 terminal 的 session 的 `SessionDemand` 寫成 `desired = ENDED`、`end_reason = instance_retired`。不寫 `SessionStatus`（W1：只有 STS agent 寫 status，agent 已經不在）。指派已經是 `ENDED` 的留第一次的 `end_reason`。沒有指派、而且 spec 不在或 spec 已是 `ENDED`，什麼都不寫。gate 把這筆 `ENDED` 留著，跟 `invalid_spec` 一樣。

N4 的「等 `WorkerStatus` 消失」在這個 key 存在時已經滿足：即使 status 不是 terminal、`WorkerStatus` 還在，也依原順序先刪 MD、TD 需求，等 view 裡這些需求不見、而且每個 provider region 都新鮮，才刪 `SessionDemand`。STS 的 region 過舊仍整段都等（W9）。`algo_id` 的釋放是兩件事：TD 需求被刪；API 的 `algoOverlap` 略過 STS instance 在同一 region 的 mirror 裡有 `/retired/{inst}` 的 session。spec 與非 terminal 的 status 留著（W5 與 `DELETE` 都要 terminal status，死去的 agent 寫不了）。marker 在的時候它們不佔 `algo_id`。立即 `DELETE` 仍要 terminal status。

**MD、TD。** 退役的 instance 留在 placement map，已經指派出去的 session 不因此改判 `invalid_spec`。provider 不在的既有行為（§3.5）照舊。尚無 `SessionDemand` 的新指派，只要 feed、selector 或帳號指到退役的 instance，就只寫 `invalid_spec`，不寫需求項目。

**清前綴。** `mftiko-retire-clean` 用該 instance 自己的 etcd 使用者，刪 W1 屬於它的 key：`election/`、`epoch`、`writer`、`agent`、`worker/`、`incarnation/`，以及 STS 的 `status/`、MD 的 `ack/`、`selector/`、`placement/`、TD 的 `ack/`。不刪 spec、demand、account、scope，也不刪 `/retired/{inst}`。一整個前綴的授權會讓活著的 agent 刪掉別人的 key，所以不做。條件是 `/retired/{inst}` 在且 `AgentRecord` 不在。沒清，controller 也不再等。

`mftiko-etcd-roles -drop <inst>` 只印該 region 的 `etcdctl user revoke-role`、`user delete`、`role delete`，不套用，也不把這個 instance 從完整的角色表拿掉。套用是部署時以 root 執行印出的命令。

**同名不能再用。** 紀錄是永久的。agent 在 `Campaign` 之前讀 `/retired/{inst}`。key 在而且讀得到，就拒絕註冊並退出，不參選、不寫 epoch、不寫 `AgentRecord`。對這把 key permission denied 表示角色表還是舊的（`EnsureAuth` 只加不收回）：當成還沒退役，照常參選，避免升級之後、角色表還沒重套時全部 agent 起不來。controller 本來就讀得到 `/mftiko/v1/`。systemd 的 `Restart=always` 不改；先套上新的角色表（agent 讀這把精確 key、api 寫它），並 `systemctl disable --now`，再 retire。步驟在 `docs/operations.md`。

**範圍。** 這一張不碰 testnet。演練是 #385。

## 4. C3：agent ⇄ shim

### 4.1 傳輸

unix socket `${WORK_DIR}/run/{plane}/{h}.sock`，`WORK_DIR` 是 `Launch.work_dir`（§4.6）。frame 是 4 bytes big-endian 長度加一則 protobuf，上限 1 MiB。agent → shim 是 `ShimRequest`，shim → agent 是 `ShimMessage`。

- shim 讀到 `Launch` 之後、spawn 之前開始 listen（§4.6 第 4 步），listen 不成就以 1 結束、不 spawn。agent 以重試 connect 等 socket 出現。
- 權限只給 agent 的 uid。shim 由 agent exec，沿用 agent 的 uid，所以 agent 的 uid 就是 shim 自己的 uid：
  - `run/{plane}` 不存在就以 0700 建立；已經存在的必須是 shim 的 uid 擁有、group 與 other 沒有任何權限，否則以 1 結束。socket 是 0600。
  - 每條連線以 `SO_PEERCRED` 檢查，uid 不同就直接關掉。root 也一樣，除非 shim 自己是 root。
- 路徑上已經有 socket 時先 connect：連得上表示另一個 shim 還在服務同一個 worker key，以 1 結束。換 incarnation 是 delete-before-create（E01-D006），舊的 shim 要先 `Release`。連不上就是殘留（shim 被 SIGKILL），刪掉重建。路徑上是別種檔案時以 1 結束，不刪。
- shim 結束時刪掉自己的 socket。
- 同時可以掛多條連線，只有一條是控制者（§4.2）。每條連線的送出有自己的佇列，寫入有逾時；agent 不讀，佇列滿了或逾時，shim 就關掉這條連線，不會因此卡住其他連線。寫入因為 agent 已經關閉（例如送完 `Stop` 就退出）而失敗時，shim 不再寫，但照樣讀完並執行它已經送出的指令，直到讀到 EOF。

### 4.2 attach 與 fencing（E01-D005）

1. agent 送 `Attach{plane, agent_instance, epoch, shim_majors, resume_from}`，`epoch` 是 §3.2 W2 的值，從 1 起。
2. 依序檢查。不通過就回錯誤，什麼都不改，原來的控制者照舊：
   - `plane`、`agent_instance` 與 `Launch` 不同 → `wrong_agent`。
   - `epoch` 小於 1 → `bad_request`。
   - `epoch` 小於 shim 接受過的最大 epoch → `stale_epoch`，`details["epoch"]` 是那個最大值。這個值在控制者斷線之後仍然保留：新 agent 斷線時，被它取代的舊 agent 重連也拿不回控制權。
3. 通過時（`epoch` 大於或等於接受過的最大值），對舊的控制者連線送 `Preempted{by_epoch}`，送完就關閉它，這條連線成為控制者。相等也接受：同一個 agent 重連時，舊的連線可能還沒斷。控制者自己再送 `Attach` 不會收到 `Preempted`。
4. 協商 major：`shim_majors` 與 shim 支援的 major 的交集裡最大的那個，放在 `Attached.shim_major`。沒有交集時 `shim_major` 是 0：attach 照樣成功，fencing 照樣生效，但這條連線只能送 `Signal`，其他指令回 `no_common_major`，也不串流事件。
5. shim 回 `Attached`，接著送最新的 `Report`，然後從 `resume_from` 開始串流事件。太舊時從最舊的開始送；中間有在確認之前就被丟掉的，第一則標 `gap`（§4.4）。
6. 只有目前控制者的指令會被執行，其他連線收到 `not_controller`，`Signal` 也一樣。
7. agent 在任何一個 shim 收到 `Preempted`，表示已經有更新的 term：它和 term 結束（§3.2 W2）一樣立刻退出，交給 systemd 重啟。被搶走的 worker 照樣在跑，只是換了控制者，所以不把它當成失聯，不 Release，也不寫 `WorkerStatus`；etcd 的寫入遲早也會因為 writer key 失敗，提前退出只是更早停手。

| `Response.error.code` | 意思 |
|---|---|
| `wrong_agent` | `Attach` 的 plane 或 instance 不是 spawn 這個 shim 的 agent |
| `stale_epoch` | `Attach` 的 epoch 小於接受過的最大值 |
| `not_controller` | 這條連線不是控制者 |
| `no_common_major` | 控制者和 shim 沒有共同的 major，只能 `Signal` |
| `bad_request` | 欄位不合法：epoch 小於 1、`signo` 不在 1–64、`Ack` 的 seq 還沒產生 |
| `unimplemented` | shim 不認得或沒有實作的指令。同一個 major 內新加的指令，舊的 shim 就回這個 |
| `exited` | worker 已經被 reap（§4.3） |
| `signal_failed` | `kill` 失敗，`message` 是原因 |
| `running` | worker 還沒被 reap 時送了 `Release`（§4.3） |
| `bad_stage` | `Init`、`Start` 不在它要的階段（§4.3）；`details["phase"]` 是目前的階段，例如 `initializing` |
| `worker_busy` | 往 worker 的佇列滿了：worker 沒在讀 fd 3。指令沒有送出，階段不變 |

**跨 major 不變的部分。** 下一個 major 可以改任何東西，除了這些：沒有共同 major 的 agent 靠它們 attach、被 fencing、送 `Signal`、看出 worker 是否還在。它們的欄位編號、型別與意思在所有 major 都相同。

- frame（§4.1），以及 `common.v1` 的 `WorkerRef`、`Error.code`。
- `ShimRequest` 的 `id`（1）、`attach`（10）、`signal`（12）；`Attach` 的 `plane`、`agent_instance`、`epoch`、`shim_majors`（1、2、3、5）；`Signal.signo`（1）。
- `ShimMessage` 的 `response`（1）、`preempted`（3）；`Response` 的 `id`、`ok`、`error`、`attached`（1–4）；`Attached` 的 `shim_release`、`shim_major`、`worker`、`state`、`pid`、`pgid`、`start_time`（1–3、5、7–9）；`Preempted.by_epoch`（1）。

### 4.3 生命週期（E01-D007）

agent 經 shim 送 `Init`、`Start`、`Stop`。shim 把 `Init`、`Start` 原樣轉給 worker，自己只記下 worker 目前的階段。生命週期是兩段（DECISIONS E01-D007）：`Init` 在 spawn 後立刻送，不等任何需求；`Start` 在依賴都就緒之後才送（STS 等 controller 把指派的 `start` 設成 true，§3.3 N2；MD、TD 的 worker 沒有跨平面依賴，`Init` 完成就送）。

shim 記下的階段是 `Attached.phase`。新的 agent 收養 worker 時以它決定接著送什麼，不必從事件推回來：

| 階段 | 進入 |
|---|---|
| `NEW` | spawn 之後 |
| `INITIALIZING` | `Init` 轉給 worker |
| `INITIALIZED` | worker 回 `Done(INIT, ok)` |
| `STARTING` | `Start` 轉給 worker |
| `STARTED` | worker 回 `Done(START, ok)` |
| `STOPPING` | 收到 `Stop`、shim 收到 SIGTERM、worker 回 `Done(…, !ok)`，或 worker 送了 `Exiting` |

worker 被 reap 之後 `phase` 停在最後一個，`state` 是 `EXITED`。

| 指令 | shim 做什麼 |
|---|---|
| `Init{payload}` | 階段是 `NEW` 時轉給 worker，否則 `bad_stage`。payload 是該平面 C5 的 `InitPayload` |
| `Start{payload}` | 階段是 `INITIALIZED` 時轉給 worker，否則 `bad_stage`：要等 worker 回 `Done(INIT, ok)`。payload 是該平面 C5 的 `StartPayload` |
| `Stop{reason, grace_ms, kill_after_ms}` | 對 worker 送 C4 `Stop{reason, grace_ms}`；`grace_ms` 到了還沒結束就對 process group 送 SIGTERM，再過 `kill_after_ms` 就 SIGKILL。0 表示不等。計時在 shim，從 shim 收到 `Stop` 起算，agent 中途消失也照樣執行。worker 已經送了 `Exiting` 時不再送 C4 `Stop`，計時照樣開始（`OnStop` 可能卡住）。只有第一個 `Stop` 設定計時，之後的 `Stop` 回 ok、不改計時；要更快就送 `Signal` |
| `Signal{signo}` | 對 worker 的 process group 送信號，`signo` 是 1–64。任何 shim major 都必須支援（§4.2）。worker 被 reap 之後回 `exited`，不再送：pid 釋出之後，同一個號碼可能成為別人的 process group。shim 先以 `waitid(WNOWAIT)` 得知 worker 結束，在與 `Signal` 互斥的情況下才 reap，所以 reap 之前送出的 `Signal` 一定送到這個 group |
| `Relay{contract, corr_id, payload}` | 轉給 worker（C5 指令），任何階段都可以 |
| `Live{contract, payload, digest}` | 轉給 worker（live config，E01-D011），任何階段都可以。shim 不記內容；worker 手上是哪一份，以它回的 `Applied` 為準 |
| `Release{}` | worker 的結束已記錄（S3）時才接受，否則 `running`。回應送出後，shim 刪除結束檔與 socket 後退出 |

worker 被 reap 之後，`Init`、`Start`、`Stop`、`Relay` 都回 `exited`。轉給 worker 的指令依收到的順序寫進 fd 3；worker 不讀時，寫入排在 shim 的佇列裡，佇列滿了就回 `worker_busy`，不會卡住其他連線。`Stop` 的 C4 `Stop` 排不進去時，計時照樣開始：SIGTERM 會在 grace 之後到，SDK 把 SIGTERM 當成 `Stop`（§9.2）。

shim 收到 SIGTERM（例如主機關機）時，自己對 worker 送 `Stop`，不先退出：`reason` 是 `shim: terminated`，grace 10 秒，再過 5 秒 SIGKILL。worker 已經在 `Stop` 的計時裡時沿用原來的計時。worker 被 reap 之後 shim 才退出，不等 `Release`。收到 SIGTERM 時 worker 已經結束的話，shim 立刻退出。SIGINT 一樣。

### 4.4 事件與緩衝

| 事件 | 緩衝 |
|---|---|
| `Started`、`Hello`、`Done`、`Stage`、`Exiting`、`Stopped`、`Applied` | 環狀緩衝（1024 則），滿了丟最舊的 |
| `Report` | 只保留最新一份；attach 時先送一次 |
| `Beat` | 不緩衝；最多每秒轉發一則。`Attached` 帶最後一次的時間 |
| `Relay`（worker 的請求） | 不緩衝；沒有控制者時，shim 立刻對 worker 回 `Undeliverable` |
| `Exited` | 環狀緩衝，另外落檔 `run/{plane}/{h}.exit.pb`，直到 `Release`（S3） |

- **快照為準（DECISIONS E01-D008）。** agent 做任何決策所依據的事實，都必須在 `Attached`（或結束檔）裡有最新值：state、phase、最後一個 stage、`Hello`、最後一次 `Beat` 的時間、`exiting`（worker 送的第一則 `Exiting`）、`exit`（記錄完的 `ExitInfo`）、`applied_digest`（worker 最後回報已套用的 live config，E01-D011），加上 attach 時先送的最新 `Report`。事件是降低延遲的通知；agent 不在時遺失的事件只少了歷史，不影響它回來之後的判斷。
- **seq。** 進環狀緩衝的事件依序編號，從 1 起，一個 shim 一個序列。`Started` 是 1。`Report`、`Beat`、`Relay` 不進緩衝，`seq` 是 0。`at_ns` 是 shim 收到的時間。
- **Ack。** `Ack{seq}` 表示 agent 不再需要 seq 以前（含）的事件，shim 提早把它們從環裡釋放；環最多保留 1024 則還沒釋放的。它不是提交：shim 不需要知道 agent 處理完了沒有，agent 也不必等持久化才送，收到就可以 Ack，或者完全不送。確認過的 seq 再送一次不改變什麼；還沒產生的 seq 回 `bad_request`。只有控制者能送，且要有共同的 major。
- **補送。** attach 成功之後，shim 先回 `Attached`（`oldest_seq` 是環裡最舊的 seq，`next_seq` 是下一則會拿到的 seq；環是空的時兩者相同。`Attached` 是同一個時間點的快照：它反映了 seq < `next_seq` 的每一則事件，不含 seq ≥ `next_seq` 的任何一則，所以 agent 拿到快照之後只需要 seq ≥ `next_seq` 的事件，更早的可以略過），接著送最新的 `Report`（有的話），再從 `resume_from` 開始送環裡的事件（0 等於 1），之後新的事件一產生就送。補送與即時的事件走同一個游標，不會漏也不會重複。控制者自己再 `Attach` 也一樣，從新的 `resume_from` 重送。沒有共同 major 的控制者不收事件。
- **gap。** agent 要的事件（從 `resume_from` 起）有一部分在 Ack 之前就因為環滿了被丟掉，補送的第一則標 `gap`。被 `Ack` 釋放的不算。`gap` 只說明歷史不完整；要知道現在的狀態，看 `Attached`。
- **Beat 逾時（E1-18）。** agent 記下每個 worker 最後一次 `Beat` 的時間（收養時取 `Attached.last_beat_at_ns`），第一次之前從 spawn 算起。超過平面 Policy 的 `BeatTimeout` 就通知 Policy（`Silent`），每段沉默只通知一次，worker 再送 `Beat` 之後重新計算；Policy 可以要求以 `beat timeout` 為理由停掉它，判定 `HUNG` 的規則屬於各平面（E9）。shim 每秒最多轉發一則 `Beat`，所以逾時至少要幾秒。這個停止不是依據需求，需求過舊（§3.2 W8）時照樣進行。
- **`Controller`（C4）。** 有控制者、而且有共同的 major 時，worker 的 `Relay` 才有人收。這件事改變時（控制者出現、離開、換了 epoch），shim 對 worker 送 `Controller{attached, epoch}`；同一個控制者再 attach 不送。worker 沒在讀 fd 3 時這則可能丟失，shim 仍然照常回 `Undeliverable`。

### 4.5 不變式

- **S1** shim 是 worker 唯一的父進程；Linux 上以 `PR_SET_CHILD_SUBREAPER` 收孫進程；shim 以 `setsid` 開新 session，由 init 收養。
- **S2** shim 消失時 worker 自行 graceful stop：socketpair 讀到 EOF；Linux 上另有 `Pdeathsig` 當備援（spawn worker 的 goroutine 必須 `LockOSThread`）。
- **S3** shim reap 之後記錄 worker 怎麼結束，等 `Release` 才退出：
  - reap 之後先把 fd 3 讀到 EOF（最多 1 秒：worker 把 fd 3 漏給孫進程時等不到），`Exiting`、`Stopped` 才不會被漏掉；再依 §5.3 合成 `ExitInfo`。
  - 寫結束檔 `${WORK_DIR}/run/{plane}/{h}.exit.pb`（`ExitRecord`：worker、`spec_hash`、pid、start time、`ExitInfo`），寫暫存檔、fsync、rename，讀的人只會看到完整的一份。權限 0600。
  - 然後在環狀緩衝加一則 `Exited`。到這裡才算記錄完：`Attached.state` 才是 `EXITED`，`Release` 才接受。
  - `Release` 刪除結束檔再退出。shim 收到 SIGTERM 而在 `Release` 之前退出時（主機關機），結束檔留著給下一個 agent。
  - shim 啟動時，同一個 worker key 還有沒收走的結束檔，就以 1 結束、不 spawn（§4.6 第 4 步）：否則新的 incarnation 會蓋掉它。agent 讀完結束檔後刪掉它（E1-17）。
- **S4** shim 持有 worker 的 stdout／stderr，寫成檔並輪替：
  - 檔案是 `${WORK_DIR}/log/{plane}/{h}.stdout` 與 `{h}.stderr`，`h` 同 §4.1 的 socket。目錄不存在就建立；shim 每次啟動都把這個目錄 Chmod 成 0750，目錄上已有的 setgid 保留，新檔才沿用部署設在 `${WORK_DIR}/log` 的 group（DECISIONS E10-D015、E10-D022）。新檔建立後再 Chmod 成 0640，不受 umask 影響（E10-D021）。已經存在的舊 log 檔不改權限（E10-D022）。agent 建立的 `{h}.shim.log`（§4.6）也一樣。
  - 依 worker key、不依 incarnation：新的 incarnation 接在同一組檔案後面寫，開頭一行 `[mftiko-shim] <時間> worker <key> incarnation <n>`。同一個 worker key 同時只有一個 shim（§4.1），所以每個檔案只有一個寫入者。
  - 檔案到了 `Launch.output.max_bytes`，寫完正在寫的那一行就輪替：`{h}.stdout` 改名成 `.1`，原來的 `.1` 改成 `.2`，依此類推；每個 stream 只留 `keep` 個檔案（含目前寫的那個），最舊的刪掉。一行不會被輪替切成兩個檔，除非它讓檔案超過 `max_bytes` 加 64 KiB：沒有任何檔案超過這個大小，更長的行在那裡切開（DECISIONS E16-D037）。預設 64 MiB、5 個。
  - worker 絕不因為輸出而阻塞：shim 一直讀 pipe，寫檔在另一個執行緒。寫檔跟不上（最多暫存 2 MiB）或寫入失敗（磁碟滿）時丟棄，並在恢復寫入的位置插入一行 `[mftiko-shim] N bytes of stdout lost here: …`。
  - worker 被 reap 之後，shim 退出前最多等 2 秒把剩下的輸出寫完；worker 留下的孫進程若還拿著 pipe，不等它。
  - 檔案不隨 `Release` 刪除。STS 的 worker key 不會重用，spec 被刪之後由 STS agent 清掉（§8.4、DECISIONS E10-D016）。
  - `{h}.shim.log` 寫到 10 MiB 就輪替，保留 3 個檔案，含正在寫的那個（DECISIONS E12-D042）。agent 仍把 shim 的 stdout、stderr 接到這個檔，不接 pipe。shim 讀完 `Launch` 之後重新開啟該檔，並把 fd 1 與 fd 2 指過去，所以 agent 不在之後輪替仍寫得進同一個檔。檔案不存在時 shim 不建立、沿用繼承的 stderr；正式環境由 agent 先建立檔案。開既有檔失敗則在 spawn 之前以 1 結束。
  - MD、TD 在啟動時，以及之後每小時，刪掉不再出現的 worker key 留下的 `{h}.stdout`、`{h}.stderr`、`{h}.shim.log` 與它們的輪替檔，最後修改時間嚴格早於可設定的天數（預設 7，`-log-retain-days`，小於 1 不接受）。還在出現的 key（觀察到的、上一輪計畫的、仍持有 `WorkerStatus` 的、接不上的 shim、還有 `{h}.sock`）不刪。socket 目錄讀不了就整輪不刪。STS 的清理仍是 spec 被刪之後，不走這條。控制行為不變（E12-D041、E12-D043）。
- **S5** shim 不認識任何平面，不解讀 C5，不連 NATS，不連 etcd，不做重啟決策。

```proto
// file: mftiko/shim/v1/shim.proto
syntax = "proto3";

package mftiko.shim.v1;

import "mftiko/common/v1/common.proto";
import "mftiko/worker/v1/worker.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/shim/v1;shimv1";

// ---------- agent 啟動 shim（§4.6） ----------

// agent exec shim 之後寫進它 stdin 的唯一一個 frame。
message Launch {
  string plane = 1;
  string agent_instance = 2;
  mftiko.common.v1.WorkerRef worker = 3;
  string spec_hash = 4;     // agent 給的，shim 不解讀，Attached 原樣帶回
  // 以下由 artifact 的 manifest 換算（§4.6 的對應表）
  string path = 5;          // rootfs ＋ entrypoint[0]，絕對路徑
  repeated string args = 6; // entrypoint[1:]；argv[0] 是 path
  repeated string env = 7;  // manifest 的 env，之後是 §5.4 的平台變數；KEY=VALUE。shim 自己加上 MFTIKO_CTL_FD=3
  string dir = 8;           // rootfs，絕對路徑；path 必須在它底下
  Credential cred = 9;      // 平面決定，不來自 manifest；沒有就沿用 shim 的身分
  string work_dir = 10;     // ${WORK_DIR}，絕對路徑；C3 的 socket 在 run/{plane}/{h}.sock（§4.1）
  Output output = 11;       // worker 的 stdout、stderr 怎麼輪替（§4.5 S4）；沒有就用預設
}

message Credential {
  uint32 uid = 1;
  uint32 gid = 2;
  repeated uint32 groups = 3; // 附加群組；空的表示沒有
}

// worker 的輸出寫在 log/{plane}/{h}.stdout、{h}.stderr，各自輪替（§4.5 S4）。0 表示用預設。
message Output {
  uint64 max_bytes = 1; // 一個檔案的上限；預設 64 MiB，不得小於 64 KiB
  uint32 keep = 2;      // 每個 stream 保留幾個檔案，含目前寫的那個；預設 5，最多 100
}

// ---------- agent → shim ----------

message ShimRequest {
  uint64 id = 1;
  oneof op {
    Attach attach = 10;
    Ack ack = 11;
    Signal signal = 12;
    mftiko.worker.v1.Init init = 13;
    mftiko.worker.v1.Start start = 14;
    Stop stop = 15;
    mftiko.worker.v1.Relay relay = 16;
    Release release = 17;
    mftiko.worker.v1.Live live = 18;
  }
}

message Attach {
  string plane = 1;
  string agent_instance = 2;
  int64 epoch = 3;
  string agent_release = 4;
  repeated uint32 shim_majors = 5;
  uint64 resume_from = 6;
}

message Ack {
  uint64 seq = 1;
}

message Signal {
  int32 signo = 1;
}

message Stop {
  string reason = 1;
  uint32 grace_ms = 2;
  uint32 kill_after_ms = 3;
}

message Release {}

// ---------- shim → agent ----------

message ShimMessage {
  oneof msg {
    Response response = 1;
    Event event = 2;
    Preempted preempted = 3;
  }
}

message Response {
  uint64 id = 1;
  bool ok = 2;
  mftiko.common.v1.Error error = 3; // code 見 §4.2 的表
  Attached attached = 4;
}

message Attached {
  string shim_release = 1;
  uint32 shim_major = 2; // 協商出的 major；0 表示沒有交集，只能 Signal（§4.2）
  mftiko.common.v1.WorkerRef worker = 3;
  string spec_hash = 4;
  WorkerState state = 5;
  string stage = 6; // 最後一個 Stage
  int32 pid = 7;
  int32 pgid = 8;
  uint64 start_time = 9; // /proc/<pid>/stat 的 starttime，防 pid 重用
  mftiko.worker.v1.Hello hello = 10;
  uint64 oldest_seq = 11;
  uint64 next_seq = 12; // 這份快照的時間點：反映了 seq < next_seq 的每一則事件，不含 seq ≥ next_seq 的任何一則（§4.4）
  int64 last_beat_at_ns = 13;
  Phase phase = 14; // 生命週期的階段（§4.3）；worker 結束後是結束前的最後一個
  mftiko.worker.v1.Exiting exiting = 15; // worker 送的第一則 Exiting；沒送過就沒有（§4.4）
  mftiko.common.v1.ExitInfo exit = 16;   // state 是 EXITED 時的 ExitInfo，與結束檔相同（§4.5 S3）
  string applied_digest = 17;            // worker 最後一則 Applied 的 digest：它手上的 live config（E01-D011）；沒送過是空的
}

// shim 記下的生命週期階段（§4.3）。
enum Phase {
  PHASE_UNSPECIFIED = 0;
  PHASE_NEW = 1;          // 還沒 Init
  PHASE_INITIALIZING = 2; // Init 已轉給 worker，還沒 Done
  PHASE_INITIALIZED = 3;  // Done(INIT, ok)
  PHASE_STARTING = 4;     // Start 已轉給 worker，還沒 Done
  PHASE_STARTED = 5;      // Done(START, ok)
  PHASE_STOPPING = 6;     // 收到 Stop、shim 收到 SIGTERM、Done 失敗，或 worker 送了 Exiting
}

enum WorkerState {
  WORKER_STATE_UNSPECIFIED = 0;
  WORKER_STATE_STARTING = 1; // 已 exec，還沒 Hello
  WORKER_STATE_RUNNING = 2;
  WORKER_STATE_EXITED = 3;
}

message Event {
  uint64 seq = 1;
  int64 at_ns = 2;
  bool gap = 3;
  oneof kind {
    Started started = 10;
    mftiko.worker.v1.Hello hello = 11;
    mftiko.worker.v1.Done done = 12;
    mftiko.worker.v1.Stage stage = 13;
    mftiko.worker.v1.Beat beat = 14;
    mftiko.worker.v1.Report report = 15;
    mftiko.worker.v1.Relay relay = 16;
    mftiko.worker.v1.Exiting exiting = 17;
    mftiko.worker.v1.Stopped stopped = 18;
    Exited exited = 19;
    mftiko.worker.v1.Applied applied = 20;
  }
}

message Started {
  int32 pid = 1;
  int32 pgid = 2;
  uint64 start_time = 3;
}

message Exited {
  mftiko.common.v1.ExitInfo exit = 1;
}

// 結束檔 run/{plane}/{h}.exit.pb 的內容（§4.5 S3）：worker 被 reap、ExitInfo 合成之後寫入，Release 時刪除。
message ExitRecord {
  mftiko.common.v1.WorkerRef worker = 1; // 哪一個 incarnation
  string spec_hash = 2;
  int32 pid = 3;
  uint64 start_time = 4;
  mftiko.common.v1.ExitInfo exit = 5;
}

message Preempted {
  int64 by_epoch = 1;
}
```

### 4.6 啟動

agent exec `mftiko-shim`，在它的 stdin 寫一個 `Launch` frame 後關掉。`Launch` 不經環境變數、不落檔，`ps` 也看不到。

三種 worker 都從 artifact 起（§8）：agent 先照 §8.3 第 1–3 步取得、檢查並解開 artifact，再把 manifest（§8.2）換算成 `Launch`。shim 只執行換算的結果，不認識 OCI，也不連 registry（S5）。

| `Launch` | 來源 |
|---|---|
| `plane`、`agent_instance` | agent 自己 |
| `worker` | worker key，與 §3.2 W6 取得的 incarnation |
| `spec_hash` | agent 對 worker 的 spec 算的雜湊，平面自訂 |
| `dir` | `${DATA}/artifacts/<image digest>/rootfs` |
| `path` | `dir` ＋ `/` ＋ `entrypoint[0]` |
| `args` | `entrypoint[1:]` |
| `env` | manifest 的 `env`（依 key 排序），之後是 §5.4 平台注入的變數。manifest 設了 `MFTIKO_` 開頭的變數就不 spawn |
| `cred` | 平面決定，不來自 manifest |
| `work_dir` | agent 的設定（`${WORK_DIR}`）；C3 的 socket 與 worker 的輸出都在它底下（§4.1、§4.5 S4） |
| `output` | agent 的設定；不設就用預設（§4.5 S4） |

shim：

1. `setsid`（已經是 session leader 就略過），再設 `PR_SET_CHILD_SUBREAPER`（S1）。agent 起 shim 時要嘛讓它開新 session（Go 是 `SysProcAttr.Setsid`），要嘛什麼都不設；只設 `Setpgid` 會讓 shim 成為 process group leader，`setsid` 就會失敗。fd 3 以上全部設成 close-on-exec，agent 讓 shim 繼承的 fd 不會傳到 worker。
2. 從 stdin 讀一個 frame，之後 stdin 換成 `/dev/null`。10 秒內沒讀到就以 1 結束。
3. 檢查 `Launch`：`dir` 是絕對路徑，`path` 是 `dir` 底下的絕對路徑（逐字比對，不解 symlink），`env` 每項都是 `KEY=VALUE`、同一個 key 不出現兩次，且不自己設 `MFTIKO_CTL_FD`。`plane`、`agent_instance` 符合 instance 名稱的語法（§2），`worker.key` 不是空的，`work_dir` 是乾淨的絕對路徑，socket 的路徑不超過 107 bytes（`sun_path` 的上限）。`output.max_bytes` 是 0 或至少 64 KiB，`output.keep` 不超過 100。不符就以 1 結束，不 spawn。
4. 開 C3 的 socket（§4.1）；確認沒有前一個 incarnation 沒收走的結束檔（S3）；再開 worker 的兩個輸出檔、寫入這個 incarnation 的標頭（§4.5 S4）。任何一步不成就以 1 結束，不 spawn。
5. 建 socketpair，exec worker：
   - fd 0 是 `/dev/null`，fd 1、2 各是一條 pipe，讀端在 shim（S4），fd 3 是 socketpair 的一端；其他 fd 一律不繼承。
   - 環境只有 `env` 加上 `MFTIKO_CTL_FD=3`，不繼承 shim 自己的。rlimit、umask 與被忽略的信號則沿用 shim 的，也就是 agent 起 shim 時的設定。
   - worker 自成一個 process group，`Signal` 送給這個 group（§4.3）；它留在 shim 的 session 裡。
   - `Pdeathsig` 是 SIGTERM（S2）。fork 它的執行緒一直活到 worker 被 reap，否則 kernel 會把那個執行緒結束當成 parent 死了。
   - 有 `cred` 就降到該 uid、gid 與附加群組，shim 需要 `CAP_SETUID`、`CAP_SETGID`；`cred` 和 shim 自己的身分相同時不需要。沒有 `cred` 就沿用 shim 的身分。uid 和 shim 不同時，shim 對 worker 送 `Signal`（以及 `Stop` 的 SIGTERM、SIGKILL）還需要 `CAP_KILL`，沒有就以 1 結束、不 spawn：否則要停 worker 時才發現殺不掉。「不同」照 kill(2) 的規則：`cred.uid` 既不是 shim 的 real uid 也不是 effective uid。
6. 開始接受 agent 的連線（§4.2）。之後 reap worker 與每個被收養的孫進程，直到一個都不剩。

exec 失敗（找不到執行檔、沒有權限）時 shim 以 1 結束，agent 從 shim 的結束得知。

shim 自己的 log 寫 stderr。agent 把它接到 `{h}.shim.log`，不接 pipe。shim 讀完 `Launch` 之後依大小輪替這個檔（10 MiB，保留 3 份，含正在寫的），重新開啟並把 fd 1 與 fd 2 指過去，所以 agent 不在之後仍寫得進檔案（E12-D042）。檔案不存在時不建立、沿用繼承的 stderr。沒有這個檔、而且讀端不在時，寫入失敗，shim 不會因此結束。

agent 這一端（`internal/platform/agent/fleet`）：

- 以 `SysProcAttr.Setsid` 起 shim，stdout、stderr 都接到 `${WORK_DIR}/log/{plane}/{h}.shim.log`（附加寫入，跨 incarnation 同一個檔，新檔 0640），不接 pipe。shim 接著自己輪替這個檔（§4.5 S4、E12-D042）。目錄是 0750（DECISIONS E10-D021、E10-D022）。
- `Launch.env` 是平面給的（manifest 的 `env`，再加平面自己的 §5.4 變數），最後由 agent 補上 `MFTIKO_PLANE`、`MFTIKO_INSTANCE`、`MFTIKO_WORKER_KEY`、`MFTIKO_INCARNATION`。
- 寫完 `Launch` 就 connect 並 `Attach`（§4.1 的重試）；shim 在 listen 之前就結束時立刻放棄，不等逾時。接著送 `Init`。
- agent 活著時由它 reap 自己起的 shim；agent 不在之後由 init 接手。
- 同一個 worker key 至多一個存活的 incarnation（E01-D006）。起下一個之前，上一個要確定不在：
  - 有結束紀錄（`Exited`，或 shim 不見之前寫下的結束檔，S3）就是不在；經 shim `Release`，或 shim 已不在時由 agent 刪掉結束檔。
  - 沒有紀錄（shim 被 SIGKILL）時，以 `Attached` 的 `pid` 與 `start_time` 查 `/proc/<pid>/stat`：pid 不存在、start_time 不同（pid 被重用）、或是 zombie，才算不在；agent 起的那個 shim 也要已經結束。讀不到 `/proc` 不算不在。
  - 還在就不起，等退避之後再試。worker 應該隨 shim 結束（E01-D004：Pdeathsig、fd 3 的 EOF），這只是保險。
- 啟動時收養（E01-D002，E1-17）：新的 term 在第一次 reconcile 之前（§3.2 W7.3）掃 `run/{plane}/` 的 `{h}.sock` 與 `{h}.exit.pb`：
  - socket 有回應：以這個 term 的 epoch `Attach`（舊 term 若還連著就被 `Preempted`），worker 的狀態取自 `Attached`（E01-D008）；`next_seq` 之前的事件已經反映在快照裡，略過。被拒為 `stale_epoch` 表示有更新的 term，agent 結束。
  - socket 有回應但 attach 不成（逾時）：保留它的 `WorkerStatus`（W7.1），不為這個 worker key 起新的 incarnation（它可能還在跑），每隔幾秒重試，直到 attach 成功或 shim 不在。
  - socket 沒有回應而有結束檔：worker 在沒有 agent 時結束，當成已結束的 worker 交給 Policy；`Release` 時由 agent 刪掉結束檔。
  - socket 沒有回應也沒有結束檔：shim 在記錄結束之前被殺，worker key 不明，無從收養；它的 `WorkerStatus` 依 W7.1 處理（需求還要它就保留）。下一個 shim 會清掉殘留的 socket（§4.1）。
  - live config 以 etcd 為唯一來源（DECISIONS E01-D011）。worker 手上是哪一份看 `Attached.applied_digest`：和從 etcd 推導出的 digest 相同就不推，不同才推。推出去還沒收到 `Applied` 的，等一段時間（預設 5 秒）再推。

agent 的 systemd unit 用 `KillMode=process` 與 `OOMPolicy=continue`（E12-D016）：shim 在 `setsid` 之後仍留在 agent 的 cgroup，`systemctl stop` 與 `restart` 只結束 agent，新起來的 agent 在同一個 cgroup 裡收養（E01-D002）。不把 shim 用 `systemd-run --scope` 搬出去。不開 `PrivateTmp=`、`ProtectSystem=` 這類每輪啟動各一份的 namespace，也不用 `RuntimeDirectory=`（unit 停下時目錄會被刪）。狀態目錄是 `StateDirectory=mftiko/<服務>`，也就是 `/var/lib/mftiko/<服務>`（E12-D003、E12-D017）。沒有 `ExecStop=`，systemd 送 SIGTERM；`TimeoutStopSec=30s`，逾時的 SIGKILL 只打到 agent（E12-D018）。`systemctl kill` 不受 `KillMode=` 限制，會殺掉這個 cgroup 裡的 shim 與 worker。

## 5. C4：shim ⇄ worker

### 5.1 傳輸

shim 在 exec 前建立 `socketpair(AF_UNIX, SOCK_STREAM)`，worker 的一端是 fd 3（`MFTIKO_CTL_FD=3`）。frame 與 C3 相同。worker → shim 是 `WorkerUp`，shim → worker 是 `WorkerDown`。兩端死掉都以 EOF 呈現。

### 5.2 流程

```
worker 啟動 ──▶ Hello
          ◀── Init(InitPayload)          STS：OnInit
          ──▶ Done(INIT, ok)
          ◀── Start(StartPayload)        STS：訂閱 feed → OnStart → 開始交付
          ──▶ Done(START, ok)、Stage(running)
              （之後：Beat 每 1 秒、Report、Relay；收到 Live 套用後回 Applied）
          ◀── Stop                       或策略自己 Exit／Fail，或 crash，或呼叫端 ctx 取消（SIGTERM）
          ──▶ Exiting(outcome, reason)
              OnStop（Stopper；HUNG、Init 失敗、Start 逾時不跑）
          ──▶ Stopped(on_stop_completed)
              exit(code)
```

- `Exiting` 一定在 `OnStop` 之前送。`OnStop` 卡住被殺時，agent 仍然知道這個 worker 原本打算怎麼結束。Go 的 worker 把這段做成 `Stopper`：有實作才在這兩則之間呼叫 `OnStop(ctx)`；沒實作的（MD、TD 目前）行為不變，`Stopped.on_stop_completed` 仍照 §5.3（E08-D009）。回傳 error 時記 false，outcome 與 exit code 不變，因為 `Exiting` 已經送出。
- `Init.deadline_ms`、`Start.deadline_ms`（E08-D007）：大於 0 而該階段逾時，不等 hook 返回，送 `Done(verb, false)`、`Exiting(INIT_FAILED, deadline)`、`Stopped(false)`，exit 10。0 表示不限時。Start 逾時不跑 `OnStop`；Start 的其他失敗要跑，因為 Init 已經成功（E08-D008）。
- **`Init` 被接受之前的其他訊息（E08-D037）：** 還沒有一則 `Init` 成功時，收到 `Init` 以外的 `WorkerDown`（`Start`、`Stop`、`Live`、`Relay`、`Controller`），或成功之後又收到一則 `Init`，都以 `INIT_FAILED` 結束：`Done(verb, false)`、`Exiting(INIT_FAILED)`、`Stopped(false)`、exit 10，不呼叫策略 hook。`Start` 的 verb 是 `START`，其餘（含第二則 `Init`）的 verb 是 `INIT`。不得回 `Done(ok)`。
- **`Init` 成功、`Start` 尚未成功時的 `Stop`（E08-D037）：** 走正常的 `DONE` 結束順序：`Exiting(DONE)`、`Stopped(false)`、exit 0。不呼叫 `OnStart`，也不呼叫 `OnStop`（`on_stop_completed` 是 false）。`OnInit` 已經跑完，不重跑。
- `OnStop` 的 ctx 不是拿來結束 Init、Start、Run 的那一個。讀過 `Stop` 時，期限是那則 `Stop.grace_ms` 的剩餘：從 worker 讀到它起算，加上 `grace_ms`。`grace_ms` 為 0 就是已經到期。之後的 `Stop` 不改這個期限（對齊 shim 只讓第一個 `Stop` 設定計時，§4.3）。只因呼叫端 ctx 取消而結束（SIGTERM 自己到，沒有 grace）時不設期限，c4 不另造一個 grace。worker 自己結束（`Run` 返回）時，期限是 plane 在 `Init` 成功後交給 c4 的 `hook_timeout_s`（E08-D009）。c4 不解析 C5 payload：Go 的介面是 `HookTimeout`，`Serve` 在 `Init` 返回後讀一次 `HookTimeout() time.Duration`；STS 把 `InitPayload.hook_timeout_s` 的秒數換成這個 duration。回 0，或 plane 不是 `HookTimeout`（MD、TD），就不限時。超過就不等 `OnStop`，exit 21，不送 `Stopped`；`Exiting` 已經送了，outcome 不改（E08-D003）。Start 失敗（非逾時）不套這個期限。
- SIGTERM（E08-D006）：Go worker 的 main（`mftiko-md-conn`、`mftiko-td-account`、SDK 的 session worker）以 `signal.NotifyContext` 把 ctx 傳入 `Serve`。ctx 取消視同 `Stop`。`Serve` 不攔訊號。
- `Beat` 由不會被 hook 阻塞的執行緒送（Go SDK 是獨立的 goroutine）。做不到的時候，由 STS agent 的 `Beat` 逾時接手（§9.7）。
- 收到 `Controller` 時更新「目前有沒有 agent」。沒有時，worker 對 agent 的請求會立刻收到 `Undeliverable`。
- live config（E01-D011）：`Init.payload` 帶第一份，`Init.live_digest` 是它的 digest；之後的每一份是一則 `Live{payload, digest}`，都是完整的期望狀態，不是增量。worker 套用成功就回 `Applied{digest}`（`Init` 的在 `Done(INIT, ok)` 之前送），失敗就不送；收到和手上相同的 live config 什麼都不做，照樣回 `Applied`。agent 以 `Applied` 判斷 worker 手上是哪一份，沒收到就隔一段時間再送。

### 5.3 結束方式與 exit code

| outcome | 觸發 | `OnStop` | exit code |
|---|---|---|---|
| `DONE` | `Stop`，或策略 `Exit()` | 跑 | 0 |
| `INIT_FAILED` | `Init`／`Start` 失敗或逾時 | 只有 Start 失敗且不是逾時才跑（E08-D007、E08-D008） | 10 |
| `CRASHED` | hook panic 或回傳 error | 跑 | 20 |
| `HUNG` | hook 卡太久 | 不跑 | 21 |
| `FAILED` | 策略 `Fail()`，或 agent 要求 fail | 跑 | 30 |
| （沒有 `Exiting`） | 被殺：OOM、SIGKILL、沒接住的 panic | 不跑 | signal，或 1–9（Go 的 runtime 錯誤是 2） |

`Run` 返回且 plane 交了時限時，`OnStop` 超過該時限的 exit code 是 21，而且不送 `Stopped`（`on_stop_completed` 視為 false）。`Exiting` 的 outcome 仍是上面這一列，不改成 `HUNG`（E08-D003、E08-D009）。

`DONE`、`FAILED` 的 `OnStop` 可以 `Cancel` 與 `BatchCancel`（E08-D067）。`Submit` 與 `Recon` 回 `ErrStopping`。`td.order` 與 `td.evt` 留到 `OnStop` 返回；撤單的 `td.order` 回覆，以及讓該單進入終態的 `td.evt`，在同一個 ctx 期限內交付，然後才退訂。期限到了就不再等。`CRASHED` 不開這條。`HUNG` 不跑 `OnStop`。

範圍保留給之後細分：10–19 初始化類、20–29 執行中失敗類、30–39 依要求結束類。

shim 是 parent，wait status 一定拿得到；`Exiting` 和 wait status 一起放進 `ExitInfo`：

| 欄位 | 來源 |
|---|---|
| `code`、`signal` | 一律依 wait status。被 signal 結束時一律以 signal 為準：`code` 是 -1，`signal` 是那個 signal，不管 worker 說了什麼 |
| `outcome`、`reason` | 有 `Exiting` 就依它：它在 `OnStop` 之前送，`OnStop` 卡住被殺時仍然說得出原本打算怎麼結束。沒有 `Exiting`：正常結束的依 exit code（0 `DONE`、10–19 `INIT_FAILED`、21 `HUNG`、20 與 22–29 `CRASHED`、30–39 `FAILED`，其餘沒有 outcome），`reason` 是 `exit code N, no Exiting`；被 signal 結束的就是被殺，沒有 outcome，`reason` 是 `signal N (名稱), no Exiting` |
| `on_stop_completed` | 依 `Stopped`；沒有就是 false |
| `at_ns` | 記錄的時間 |

### 5.4 worker 的環境合約

| env | 內容 |
|---|---|
| `MFTIKO_WORKER_KEY`、`MFTIKO_INCARNATION` | 身分 |
| `MFTIKO_PLANE`、`MFTIKO_INSTANCE` | 所屬 agent |
| `MFTIKO_CTL_FD` | `3` |
| `MFTIKO_NATS_URL` | NATS 的位址。worker 沒有 etcd 的存取權 |
| `MFTIKO_NATS_CREDS` | 只有 MD：所屬 instance 的 NATS 憑證。STS 的 session worker 與 TD 的 account worker 沒有這個變數：憑證每個 session、每個帳號一份，經 `Init` 送進去（DECISIONS E09-D006、E06-D011） |
| `GOMEMLIMIT`、`GOMAXPROCS` | Go runtime |
| `MFTIKO_VOLUME_DIR` | 只有 STS：session 的可寫目錄，跨 incarnation 保留（E09-D004）。第一次 spawn 前建立，權限 0700（E09-D077） |
| `MFTIKO_INPUT_DIR` | 只有 STS：`inputs` 解開的位置，每個 input 一個子目錄（E09-D004）。解完後檔案 0444、目錄 0555，worker 不應寫入（E09-D075） |
| `MFTIKO_LOG_LEVEL` | 只有 STS：agent 行程有設這個變數時原樣傳給 session worker（含空字串）。沒設就不傳，worker 預設 info。trace、debug、info、warn、error；其他值當 info（E15-D021） |
| `MFTIKO_LOG_FORMAT` | 只有 STS：同樣只在 agent 有設時傳遞。json（預設）或 console（E15-D021） |

spawn spec 和憑證不走環境變數，也不落檔：都在 `Init` 的 payload 裡，經 socketpair 送進去。

```proto
// file: mftiko/worker/v1/worker.proto
syntax = "proto3";

package mftiko.worker.v1;

import "mftiko/common/v1/common.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1;workerv1";

// ---------- worker → shim ----------

message WorkerUp {
  oneof msg {
    Hello hello = 1;
    Done done = 2;
    Stage stage = 3;
    Beat beat = 4;
    Report report = 5;
    Relay relay = 6;
    Exiting exiting = 7;
    Stopped stopped = 8;
    Applied applied = 9;
  }
}

message Hello {
  string kind = 1;               // session | account | conn
  string release = 2;
  repeated string contracts = 3; // 支援的 C5 契約，例如 "mdctl.v1"
  int32 pid = 4;
}

enum Verb {
  VERB_UNSPECIFIED = 0;
  VERB_INIT = 1;
  VERB_START = 2;
}

message Done {
  Verb verb = 1;
  bool ok = 2;
  string error = 3;
}

message Stage {
  string name = 1;
}

message Beat {
  uint64 seq = 1;
  bytes progress = 2;
}

message Report {
  string contract = 1;
  bytes payload = 2; // 該平面 C5 的 Report，最新一份取代舊的
}

message Relay {
  string contract = 1;
  bytes corr_id = 2;
  bytes payload = 3;
}

message Exiting {
  mftiko.common.v1.Outcome outcome = 1;
  string reason = 2;
  string detail = 3;
}

message Stopped {
  bool on_stop_completed = 1;
}

// worker 已經套用的 live config（DECISIONS E01-D011）：Init 成功之後回報 Init.live_digest，套用一則 Live 之後回報它的 digest。
// 套用失敗就不送；agent 照它判斷 worker 手上是哪一份。
message Applied {
  string digest = 1;
}

// ---------- shim → worker ----------

message WorkerDown {
  oneof msg {
    Init init = 1;
    Start start = 2;
    Stop stop = 3;
    Relay relay = 4;
    Undeliverable undeliverable = 5;
    Controller controller = 6;
    Live live = 7;
  }
}

message Init {
  string contract = 1;
  bytes payload = 2; // 該平面 C5 的 InitPayload
  uint32 deadline_ms = 3;
  string live_digest = 4; // payload 裡初始 live config 的 digest；Init 成功之後以 Applied 回報
}

message Start {
  string contract = 1;
  bytes payload = 2; // 該平面 C5 的 StartPayload
  uint32 deadline_ms = 3;
}

message Stop {
  string reason = 1;
  uint32 grace_ms = 2;
}

// live config：完整的期望狀態，不是增量；worker 以 diff 套用，收到和手上相同的就什麼都不做（DECISIONS E01-D011）。
message Live {
  string contract = 1;
  bytes payload = 2; // 該平面 C5 的 live config
  string digest = 3; // agent 算的，worker 不解讀，套用之後以 Applied 原樣回報
}

message Undeliverable {
  bytes corr_id = 1;
}

message Controller {
  bool attached = 1;
  int64 epoch = 2;
}
```

## 6. C5：各平面的 payload

下行的 `Command` 一律是完整快照，帶 `Version(epoch, seq)`；worker 只套用比手上大的。上行的 `Report` 也是完整快照，最新一份取代舊的。agent 輪換之後，新 agent 再推一次完整快照即可。STS 的 bindings 第一份放在 `Start`，seq 為 1；之後內容一變 seq 加 1，以 `Command` 推送。`Start` 之前的變化不推送，只更新 `Start` 要帶的內容。同一個 epoch 裡換 incarnation（重啟）時，即使 bindings 沒變，新的 `Start` 的 seq 也接下去加 1，不回到 1（E09-D071）。spec 換了編碼，替換後那個 incarnation 的 `Start` 從 1 起（E09-D061）。seq 只在記憶體，agent 輪換後 epoch 變大、seq 從 1 重來（E09-D061、E09-D022）。

### 6.1 STS：`stsctl.v1`

```proto
// file: mftiko/stsctl/v1/stsctl.proto
syntax = "proto3";

package mftiko.stsctl.v1;

import "mftiko/common/v1/common.proto";
import "mftiko/session/v1/session.proto";

import "mftiko/stsctl/v1/selector.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/stsctl/v1;stsctlv1";

message InitPayload {
  string session_id = 1;
  uint32 incarnation = 2;
  string sts_instance = 3;
  string name = 4;
  mftiko.session.v1.StrategyRef strategy = 5;
  bytes params = 6;
  repeated mftiko.session.v1.FeedDecl feeds = 7;
  repeated mftiko.session.v1.AccountDecl accounts = 8;
  NatsCredentials nats = 9; // 這個 session 專屬的 NATS 憑證，只經 socketpair 送進去（DECISIONS E09-D006）
  // 以下兩個是 STS agent 解析後的實值（DECISIONS E08-D003）：spec 寫 0 表示用預設，agent 換成它的預設值再填，
  // 所以這裡不會是 0。SDK 不知道預設值；收到 0 是 agent 的錯，以 INIT_FAILED 結束。
  uint32 recv_window_ms = 10; // MD 事件的最長壽命，prehook 用（SessionSpec.recv_window_ms）
  uint32 hook_timeout_s = 11; // 單一 hook 的硬上限，watchdog 用（SessionSpec.limits.hook_timeout_s）
  mftiko.session.v1.EventLog event_log = 12; // SessionSpec.event_log 原樣；沒有就是關閉（E20-D007）
}

// STS agent 為這個 session 簽的 user JWT。權限見 PROTOCOL §7。
message NatsCredentials {
  string user_jwt = 1;
  string seed = 2;         // NKey seed，只在進程記憶體裡
  string inbox_prefix = 3; // _INBOX_{session_id}；SDK 以它設定 CustomInboxPrefix
}

message StartPayload {
  Bindings bindings = 1;
}

message Command {
  oneof cmd {
    Bindings bindings = 1; // 綁定變化（selector 換成員、資源 DEAD 等）
    Fail fail = 2;
  }
}

message Fail {
  string reason = 1;
}

// ack 的完整快照：controller 整理進 SessionDemand.bindings（§3.3），STS agent 轉成這個格式送給 worker。
message Bindings {
  mftiko.common.v1.Version version = 1; // STS agent 為每個 session 產生，不是 etcd revision
  repeated FeedBinding feeds = 2;
  repeated SelectorBinding selectors = 3;
  repeated AccountBinding accounts = 4;
}

message FeedBinding {
  string feed = 1;
  string md_instance = 2;
  string subject = 3;
  BindingState state = 4;
}

message AccountBinding {
  string name = 1;
  int64 api_id = 2;
  BindingState state = 3;
  mftiko.common.v1.WorkerRef worker = 4;
}

message Report {
  mftiko.common.v1.Version bindings_applied = 1;
  string hook = 2;
  uint64 hook_blocked_ms = 3;
  uint64 hook_slow = 4;
  repeated QueueStat queues = 5;
  EventLogStat event_log = 6; // 只在事件紀錄開啟時有（E20-D007）
}

// 策略事件紀錄的累計筆數，從 worker 起算（E20-D007）。
message EventLogStat {
  uint64 records = 1; // 已寫進檔案的
  uint64 dropped = 2; // 沒寫進檔案的：ring 滿、寫檔失敗
}

// name 是 td 或 md（E08-D003）。
message QueueStat {
  string name = 1;
  uint32 depth = 2;
  uint64 dropped = 3;    // md：因超過 recv_window_ms 或 buffer 滿而丟掉的則數
  uint32 max_age_ms = 4; // 上一個回報週期內，交給 hook 的事件中最老的那則的年齡
}

// 綁定的狀態，對應 provider 的 ack（§3.5）。值與 state.v1.EntryState 相同；stsctl 自己定義，策略的契約才不綁在 etcd 的
// schema 上（DECISIONS E00-D007）。
enum BindingState {
  BINDING_STATE_UNSPECIFIED = 0; // provider 沒有 ack（沉默）
  BINDING_STATE_PENDING = 1;
  BINDING_STATE_READY = 2;
  BINDING_STATE_REJECTED = 3;
  BINDING_STATE_DEAD = 4;
}
```

```proto
// file: mftiko/stsctl/v1/selector.proto
syntax = "proto3";

package mftiko.stsctl.v1;

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/stsctl/v1;stsctlv1";

// selector 的綁定與成員。形狀在 E5 定（#7、#208），留在草案清單（DECISIONS E09-D091）。

message SelectorBinding {
  string name = 1;
  string md_instance = 2;
  Universe universe = 3;
  string subject_prefix = 4; // 成員的 subject 是 {subject_prefix}.{topic}.{ticker}。前綴是 md.v1.f.{inst}（E04-D055）。NATS topic 用人讀的名字，不用 UID
}

// selector 目前的成員。欄位與 state.v1.Universe 相同。
message Universe {
  uint64 epoch = 1;
  repeated string members = 2; // 成員是商品。今天是 UniversalTicker；改成商品 UID 是後續（E02-D003）。selector 本身沒有 UID
  string current = 3;          // 只有 rolling_future。這是 selector，尚未定，不在 E02-D003 的範圍；selector 沒有 UID
  repeated string topics = 4;
}
```

### 6.2 MD：`mdctl.v1`

```proto
// file: mftiko/mdctl/v1/mdctl.proto
syntax = "proto3";

package mftiko.mdctl.v1;

import "mftiko/common/v1/common.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1;mdctlv1";

message InitPayload {
  string venue = 1;
  string route = 2; // 由 adapter 從解析後的商品推得（E04-D003、E02-D002）
  uint32 n = 3;
  string md_instance = 4;
  // 實際連線的 URL。host 由 MD instance 的設定選：預設，或交易所提供的替代 endpoint（E04-D003）。換 URL 要換 incarnation。
  string url = 6;
  // 上次上報的 conn_epoch。0 表示還沒有上報過，第一次撥號用 1（E04-D009）。
  uint64 conn_epoch = 7;
  // 等快照時緩衝的筆數上限。0 表示 10000。到了就丟掉緩衝，進行中的快照作廢（E04-D024）。
  uint32 book_buffer_max = 10;
  // 等快照時緩衝的時間上限，毫秒。0 表示 10000。到了就丟掉緩衝，進行中的快照作廢（E04-D024）。
  uint32 book_buffer_ms = 11;
  // 每個 feed 的 tape 時間窗，毫秒。0 表示 10 分鐘。先到這個窗或 tape_max_events 就從最舊的砍（E04-D038、E04-D049）。
  uint32 tape_window_ms = 12;
  // 每個 feed 的 tape 筆數上限。0 表示 100000。
  uint32 tape_max_events = 13;
  // 這個 worker 全部 tape 的位元組上限。0 表示 256 MiB。訊息、slot、索引與 chunk 都算。超過時回收最舊的 64 KiB chunk（E04-D058）。
  uint64 tape_budget_bytes = 14;
}

// Start 沒有 payload：連上 websocket，等第一份 Desired。
message StartPayload {}

message Command {
  oneof cmd {
    Desired desired = 1;
  }
}

// 這條連線上該有的 atom，完整清單。
message Desired {
  mftiko.common.v1.Version version = 1;
  repeated AtomAssignment atoms = 2;
}

message AtomAssignment {
  string atom_id = 1;
  repeated string feeds = 2; // 這個 atom 要發佈的 feed（atom → 事件 1:N）
  bool record = 3;           // 忽略。錄不錄由 conn worker 依 topic 決定（E04-D047）。定案時保留（E04-D060）
  // SYM 的 exchTicker。worker 從自己的活躍表讀。沒有這份表、而且 atom_id 已給時，用這裡的值。不從 channel 解析（E04-D026、E02-D002）。
  string exch_ticker = 4;
  // SYM 的 price_tick。跟 exch_ticker 同一張表、同一時刻。
  // 缺或小於等於 0 時這本訂單簿只記日誌、不維護（E04-D033）。
  double price_tick = 5;
}

message Report {
  mftiko.common.v1.Version applied = 1;
  uint64 conn_epoch = 2; // 每次重連 +1
  ConnState state = 3;
  string reason = 4;
  double msg_rate = 6;
  // 這條連線上每一筆 feed 的快照，完整清單。feed 是 topic.UniversalTicker。
  // 不在活躍表，或這條 route 訂不了，是 REJECTED。在表上但不是 TRADABLE 是 PENDING，這輪不訂。
  // channel 被交易所 ack 之後，掛在上面的每一筆 feed 是 SUBSCRIBED。
  repeated FeedStatus feeds = 7;
  // 發布用的 NATS 是否連著。沒填表示這個 worker 不上報（TD、STS，或還沒接到 bus）。
  // md conn worker 在斷線與重連時都填，經 shim 的 socketpair 送出，不經 NATS（E12-D062）。
  // 不改 feed 的 SUBSCRIBED：READY 仍是交易所 ack 過的訂閱（E12-D063）。
  optional bool bus_up = 8;
}

enum ConnState {
  CONN_STATE_UNSPECIFIED = 0;
  CONN_STATE_CONNECTING = 1;
  CONN_STATE_LIVE = 2;
  CONN_STATE_DOWN = 3;
}

message FeedStatus {
  string feed = 1; // topic.UniversalTicker
  FeedState state = 2;
  string reason = 3; // REJECTED 或還沒訂的 PENDING 才填
}

enum FeedState {
  FEED_STATE_UNSPECIFIED = 0;
  FEED_STATE_PENDING = 1;
  FEED_STATE_SUBSCRIBED = 2; // 所在 channel 已被交易所 ack
  FEED_STATE_REJECTED = 3; // 不在活躍表，或這條 route 訂不了
}
```

`InitPayload.conn_epoch` 是 shim 留著的最新一份 `Report`。0 表示這條連線還沒有上報過，第一次撥號用 1。新行程第一次撥號，以及同一個行程裡每一次重連，都先把下一個號寫進 `Report`，這次寫完才撥；撥上之後 `md.f` 才用這個號。撥不上不消耗這個號，行程還在的話下一次還是報同一個。行程若在寫完 `Report` 之後、撥上之前結束，shim 留著的就是這個還沒用過的號，下一個行程從它接著加。shim 退出之後這份快照就沒了，下一次從 1 起。不寫 etcd。agent 在重拉前抄走這個號、寫進下一次 `Init`，是另一張票。

`book_depth` 的 `reserved` 已刪除，欄位號碼不重排（E04-D053、E04-D060）。沒有 top-N。`book_buffer_max`、`book_buffer_ms` 為 0 時用預設：10000 筆、10 秒（E04-D024）。`tape_window_ms`、`tape_max_events`、`tape_budget_bytes` 為 0 時用預設：每個 feed 10 分鐘或 100000 筆，先到先砍，整個 worker 的 tape 256 MiB（E04-D038、E04-D049、E04-D058）。這 256 MiB 含訊息、slot、索引與 chunk。超過時回收最舊的 64 KiB chunk。大於 32 KiB 的事件不錄，改記 gap（E04-D059）。錄不錄由 topic 決定（`trade`、`aggtrade`、`liquidation`），`AtomAssignment.record` 忽略（E04-D047）。`AtomAssignment` 的 `atom_id` 空白時，`feeds` 是 `topic.UniversalTicker`。conn worker 在 Init 載入該 venue 的活躍表，自己推出 atom，並 diff 訂閱；`exch_ticker` 與 `price_tick` 從這張表讀。沒有表、而且 `atom_id` 已給時，才用 assignment 上的值。不從 channel 解析。`price_tick` 缺或小於等於 0 時這本訂單簿只記日誌、不維護（E04-D033）。429／418 沒有 `Retry-After` 也沒有 `ResetAt` 時的等待是行程旗標 `-rate-hold`，不在這份 payload 裡。SnapshotREST 抓一張 Depth 之後只套增量，不自己重抓（E04-D026）。SnapshotStream 不打 REST；斷號或 checksum 失敗只重訂該 channel，下一則串流快照是 `reset`（E04-D034）。本地簿是刻度環，環長預設 2048（E04-D030）。

conn worker 只照 `Desired` 對交易所做 subscribe／unsubscribe 的 diff：observed 以 `conn_epoch` 為鍵，舊 epoch 晚到的 ack 丟棄；重連後 observed 歸零，下一輪補齊。refcount 與 linger 都在 MD agent（§3.4）。每一則 `Report` 都是完整快照，帶目前的 `conn_epoch` 和 `feeds`。交易所 ack 一個 channel 時，掛在上面的 feed 改成 `SUBSCRIBED`；不在活躍表或這條 route 訂不了的是 `REJECTED`。查表暫時失敗時維持上一份快照。

### 6.3 TD：`tdctl.v1`

```proto
// file: mftiko/tdctl/v1/tdctl.proto
syntax = "proto3";

package mftiko.tdctl.v1;

import "mftiko/td/v1/td.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1;tdctlv1";

message InitPayload {
  int64 api_id = 1;
  string kind = 2; // 帳號種類（E03-D001），同 state.v1.Account.kind
  string td_instance = 3;
  uint32 cancel_on_disconnect_s = 4;
  Credentials credentials = 5; // 交易所的憑證，只經 socketpair 送進去
  NatsCredentials nats = 6; // 這個帳號專屬的 NATS 憑證，只經 socketpair 送進去（DECISIONS E06-D011）
  // 交易所的 host，由 TD instance 依帳號種類設定（E06-D016，比照 MD 的 url，E04-D003）。空的是 adapter 的預設。
  string rest_url = 7;
  string stream_url = 8; // 私有 websocket
  bool simulated = 9; // 交易所的模擬交易模式是旗標而不是另一個 host 時（OKX）
  bytes params = 10; // 帳號的 worker.params，JSON 物件（E24-D023）。內建的 worker 與沒有宣告的都是空的
}

message Credentials {
  string key_type = 1; // hmac | ed25519
  string key = 2;
  string secret = 3;
  string passphrase = 4;
}

// TD agent 為這個 api_id 簽的 user JWT。權限見 PROTOCOL §7。
message NatsCredentials {
  string user_jwt = 1;
  string seed = 2; // NKey seed，只在進程記憶體裡
  string inbox_prefix = 3; // _INBOX_td_{api_id}；worker 以它設定 CustomInboxPrefix
}

// Start：建 HTTP 連線池、連私有 websocket、recon。全部完成才回 Done(START, ok)，之後才服務 td.order（E06-D010）。
message StartPayload {}

message Command {
  oneof cmd {
    Drain drain = 1;
  }
}

// drain-replace 的第一步：不收新單，等在途 ack 收齊。一期沒有人送它，新單的拒單碼等 drain-replace 落地時再加（E06-D010）。
message Drain {
  uint32 deadline_ms = 1;
}

message Report {
  mftiko.td.v1.AccountState state = 1; // 與 td.view 回覆的 state 相同（E06-D006）
  string reason = 2;
  int64 reconciled_at_ns = 3;
  uint32 open_orders = 4;
  uint32 inflight = 5;
  bool draining = 6;
  // 這個 incarnation 下過單的商品（UID，E02-D003）→ 第一次 Submit 的時間（DECISIONS E06-D001）。TD agent 依此寫 `/td/{inst}/scope/{api_id}/{uid}`（§3.1，DECISIONS E21-D009），PMS 經 API 的 `/scopes` 讀。
  // 新商品的第一筆單：worker 先送出含它的 Report，再送單。
  map<uint32, int64> first_submit_ns = 7;
}
```

**account worker（E06-D014，E6-06）。** C4 的生命週期由 `contract/wire/c4` 實作，worker 只處理 tdctl 的 payload。

- **Init**：解 `InitPayload`，依 `kind` 建 `exchange.Account`。以下情形是 `INIT_FAILED`，reason 不引用憑證內容：
  - 帳號種類不認得。
  - 帳號種類交易不只一個 venue：reason 是 `kind_unsupported`，一期不跑 BinancePM。
  - 憑證的 key type、key、secret、passphrase 不合該種類。
- **連線分兩種角色：**
  - **事件連線**：帶私有事件的那一條。`TradeLimits.Events` 為真時是 trade stream（Binance 現貨），否則是 `PrivateStream`。
  - **下單連線**：不帶事件的 trade stream（OKX、Bybit、Binance UM），另外開。
- **`Start`**：開連線，等事件連線 Ready，跑完 `Snapshot` 的每一頁之後，送 `Report(READY, reconciled_at)`，再回 `Done(START, ok)`。
  - 失敗的撥號與 recon 一律退避重試，上限是 shim 的 Start 期限。
  - 交易所拒絕憑證是 `INIT_FAILED`，reason `auth`，不再重撥。
  - 雙向持倉是 `INIT_FAILED`，reason `hedge_mode`。
- **執行中：**
  - 事件連線斷線：`Report(DEGRADED, stream_lost)`。重連、recon 之後回到 `READY`。持倉模式只在 Start 檢查（E06-D016）。
  - 下單連線斷線：狀態不變。worker 重撥，期間下單改走 REST，不拒單（E06-D014、E06-D024）。
  - 連線快到 `MaxLifetime`：先接上新連線再關舊的，不經過 `DEGRADED`。事件連線換完跑一次 recon，`Recon` 的 reason 是 `RECONNECT`，期間維持 `READY`，完成時再送 `Report(READY)`（E06-D035–E06-D037，修改 E06-D014）。下單連線的換線不 recon、狀態不變。
  - 重撥時交易所拒絕憑證：以 `CRASHED` 結束，reason `auth`，exit 20。
- **帳號狀態（E06-D015，E6-07）：** worker 從 Init 起以 `InitPayload.nats` 連 NATS，載入 venue 的活躍表，並回答 `td.view.{td_instance}.{api_id}`。OMS 只放活著的單，終態的 `OrderUpdate` 發出之後就刪掉；`td.view` 的 `Recon` 只回活著的單。OMS 與交易所之間以 `order_id` 對單（事件、recon、查單）。交易所還沒給號的單，第一則帶著同一個 `client_order_id` 的訊息先對上，再記下 `order_id`。沒有 client id 的單只以 `order_id` 追蹤，不發起查單。系統裡面（策略、`td.order`、`Cancel`、`BatchCancel`、`td.view`、向外的 `OrderUpdate`）以 cloid 為鍵。recon 期間到的事件先排著，快照取代狀態、發 `Recon` 之後依序重放；`filled_qty` 與狀態不倒退，終態不復活。斷線期間從快照消失的掛單記成 `UNKNOWN`，接著查單：已有 `order_id` 用它，否則用 cloid（E06-D005、E06-D017、E06-D022）。交易所的寫法換成 UID，數量乘 `ContractSize`；SYM 沒有的商品丟掉。槓桿快取取自持倉的 leverage。
- **下單與撤單（E06-D018–E06-D028，E6-08、E6-09）：** `Start` 成功之後才訂 `td.order.{td_instance}.{api_id}`。本地拒絕是回覆裡的 1xx，什麼都沒送出，不發 `td.evt`。檢查依序，先碰到的先回：
  - `Submit`、`Cancel` 的 `client_order_id` 是空的，是 106。TD 不解碼 `client_order_id`，把它當成不透明的字串（E06-D033）。
  - 冪等只記這次執行的記憶體（最近 24 小時或 10 萬筆，先到者），不持久化（E06-D018）。比的是 `uid`、`side`、`order_type`、`qty`、`quote_qty`、`price`、`tif`、`reduce_only`、`params`，不含 `session_id` 與 `recv_window_ms`；數量與價格用刻度相等（E00-D008）。內容不同回 106，不送出；內容相同回原本的結果，不送出，本地拒絕也算（E06-D019）。recon 取回、記憶體裡還沒有的活單：重疊的欄位相同回 `accepted`，不同回 106，而且這次不對的嘗試不記進記憶體。記憶體過期之後，OMS 裡還活著的單仍不重送。撤單不是同一筆 cloid 的重送。
  - 商品要在活躍表且 `TRADABLE`，否則 106。價格依方向對齊 tick（買單 `SnapDown`、賣單 `SnapUp`，E00-D008），數量對齊 `qty_step` 再檢查是否整張；不合上下限、限價沒有價格、side 或類型沒給、數量與 `quote_qty` 都沒有，都是 106。`ContractSize` 是 0 或 1 時不檢查整張。
  - venue 不在這個帳號種類的可交易清單是 105。`params` 的 `positionSide`、`posSide`、`positionIdx` 是 103。執行中不檢查持倉模式（E06-D016）。
  - `DEGRADED` 時新單是 102；`Cancel` 與 `BatchCancel` 不受影響（E06-D003、E06-D027）。`OrderRate` 在送出前檢查。`Submit` 用到 90%（`used * 10 >= limit * 9`）是 108（E06-D021）。`Cancel` 與 `BatchCancel` 不受這條 90% 限制，可用到 100%（E06-D028，修改 E06-D021）。`Cancel` 算一張。`BatchCancel` 算一筆，不問清單裡有幾張。放不進這一筆才是 108，什麼都不送、不排隊。本地拒絕與冪等重放不扣額度。交易所回報的 bucket 對得上才併進用量。429 與 418 依 `Retry-After` 停送，沒有就等到回報的 `ResetAt`，再沒有用 `-rate-hold`（預設 1 分鐘，E04-D020）。停送期間含查單在內都不送，回 108，不排隊、不重試。已經送出才收到 429 或 418 是讀得到的拒絕：下單發 `REJECTED`、撤單發 `CANCEL_REJECTED`，code 是 HTTP 狀態；108 只出現在 `td.order` 的回覆。
  - 通過的請求先回 `accepted`，再送出。這個 incarnation 裡某商品的第一筆會送出的單，先送含 `first_submit_ns` 的 `Report`，送失敗不擋這張單（E06-D001）。
  - `TradeStream` 可用就走它的 WS；不可用，或請求還沒寫出去，改走 REST，不拒單（E06-D024）。`DEGRADED` 時撤單走 HTTP，即使下單連線還在（E06-D003）。寫出去之後的錯誤是 `ErrUnknownOutcome`，不改走 REST、不重送。adapter 在送出前組不出請求是 `REJECTED`，code 106，不查單。
  - 下單沒有回答：OMS 記 `UNKNOWN`，發 `OUTCOME_UNKNOWN`。撤單沒有回答：`status` 不變，`cancel_sent_ns` 保留（E06-D010）。查單時點是送出時間＋這筆解析後的有效期＋時鐘誤差，在那之前不查。已有 `order_id` 時查單只帶它，還沒有才用 `client_order_id`（E06-D017）。查到發 `OrderUpdate`，cause `RECONCILED`；查無此單是 `REJECTED`，code 120。查詢失敗從 1 秒加倍到 30 秒並持續重試；從第一次失敗起超過 5 分鐘，帳號標成 `DEGRADED`，reason `query_failed`，不蓋掉已經是 `stream_lost` 的（E06-D022）。事件連線斷線會把 `query_failed` 改成 `stream_lost`。每一筆失敗中的查單都有結論（查到或 `ErrNotFound`），而且事件連線在，才回到 `READY`。限速停送不算查單失敗。recon 把單記成 `UNKNOWN`、又沒有在途的查單時點時，立刻查。
  - `recv_window_ms` 為 0 用 `-validity`（0 是 5 秒）；負值當 0；超過 60 秒壓到 60 秒（E06-D020，修改 E06-D017）。時鐘誤差是 `-clock-skew`，預設 1 秒。目標單已有 `cancel_sent_ns` 時再撤，回 `accepted`，不再送。`Cancel` 只收 `client_order_id`（欄位 4 已刪，號碼不重排，E06-D029）。OMS 以 cloid 找到活單，送出時帶上那張單的 `order_id`；還沒有才用 `client_order_id`。`UNKNOWN` 可以用 cloid 撤，不回 107（E06-D023）。
  - `BatchCancel`（E06-D025–E06-D028）帶明確的 `client_order_id` 清單（`order_id` 欄位已刪，號碼不重排，E06-D029）。TD 以 client id 找到 OMS 裡的活單，送出時帶上那張單的 `order_id`（還沒有才用 client id），轉成一筆 `CancelBatch`。不挑單、不檢查歸屬、不分批、不排隊、不重試，也不走 `TradeStream`。解不開成平台 cloid 的 client id 不屬於任何 algo，但仍能指名那張單。空清單、或其中一筆沒有 `client_order_id`，是 106。`Limits.CancelBatch` 為 1 時是 106，reason 說明這個方法不能用，不改走單筆 `Cancel`。長過交易所上限仍送出，交易所的拒絕原樣記在各張單上。清單裡任何一張對不到活單，整筆 107，什麼都不送。任何一張的商品解不出來，整筆 106，什麼都不送；別的 `BatchCancel` 不受影響。通過之後回 `accepted`（回覆的 `client_order_id` 是空的），每一張先發 `CANCEL_REQUESTED` 並設定 `cancel_sent_ns`，已經在途的也照送。這則訊息沒有 `recv_window_ms`，有效期用 instance 預設。整筆結果不明（`ErrUnknownOutcome`，或沒有逐張的結果）時，批內每張維持原狀態與 `cancel_sent_ns`，各自查單（已有 `order_id` 用它，否則用 cloid），不重送（E06-D026、E06-D022）。整筆或其中一張被讀得到地拒絕，那張發 `CANCEL_REJECTED`。`DEGRADED` 照常（E06-D027）。一次撤掉某 algo 的全部掛單是 STS SDK 的事：SDK 照 `ViewReply.cancel_batch` 自己拆批，沒有批次撤單就改走單筆 `Cancel`（E06-D031）。`AccountSettings.cancel_on_disconnect_s` 與 `CancelOnDisconnect` 不接（E06-D025）。
- **其他：**
  - 每次 recon 都會送 Report（`reconciled_at_ns` 變了）。
  - TD 還沒有 live config：收到 `Live` 照樣回 `Applied`。
  - REST 與私有 websocket 的 host 是 TD instance 依帳號種類的部署設定，由 td-agent 的 `-endpoints`、`-rest-endpoints`、`-simulated` 決定，經 `InitPayload.rest_url`、`stream_url`、`simulated` 交給 worker（E06-D016）。

**td-agent（E06-D016，E6-10）。** 讀 `/td/{inst}/demand/` 與 `/td/{inst}/account/`。一個 `api_id` 有需求就跑一顆 account worker（worker key `account/{api_id}`），最後一個需求離開後等 linger（預設 5 秒）才停。API 的 `td_replica_grace` 必須 ≥ 這個 `-linger`，否則 worker 可能在帳號副本被刪之後被判 `REJECTED`（`account_not_found`），而不是正常退出（E21-D005、E21-D050、E21-D058）。帳號不存在、停用、種類不認得、`kind_unsupported`、憑證打不開，ack 是 `REJECTED`，不跑 worker。worker 回報 `READY` 或 `DEGRADED` 時 ack 是 `READY`；以 `auth`、`hedge_mode`、`kind_unsupported` 結束時是 `REJECTED`，不重拉；重拉用完是 `DEAD`。spawn 時才解封憑證，並簽一份這個帳號專屬、不到期的 NATS user。TD 不檢查 `algo_ids`：STS agent 檢查自己的 session（E06-D016）。

## 7. C6：資料面（NATS）

| subject | 型態 | 發佈者／服務者 | 訂閱者／呼叫者 |
|---|---|---|---|
| `md.v1.f.{inst}.{topic}.{ticker}` | pub | MD conn worker | session worker |
| `md.v1.view.{inst}.{topic}.{ticker}` | req | 持有該 feed 的 MD conn worker | session worker |
| `md.v1.f.{inst}.{source_id}.{topic}.{ticker}` | pub | 宣告的 MD worker（§13.5） | session worker |
| `md.v1.view.{inst}.{source_id}.{topic}.{ticker}` | req | 持有該 feed 的宣告的 MD worker（§13.6） | session worker |
| `md.v1.fetch.{venue}` | req | 連得到該 venue 的 md.fetch replica（queue group，E04-D018、E04-D056） | session worker |
| `td.order.{td_instance}.{api_id}` | req | TD account worker | session worker |
| `td.view.{td_instance}.{api_id}` | req | TD account worker | session worker |
| `td.evt.{td_instance}.{api_id}` | pub | TD account worker | session worker、API |
| `sym` | req | SYM（queue group） | session worker（經 SDK）、account worker、conn worker、md.fetch，以及外部的 PMS（與 mftiko 共用 SYM，§7.3）。MD agent、TD agent、API 不查 |
| `sym.v1.changed.{venue}.{category}` | pub | SYM | 載入了該 `(venue, category)` 的進程（§7.3） |

- 資料面不用 NATS header：subject 決定訊息種類，payload 是該種類的 wrapper。`md.f` 的 payload 前面多一段固定長度的 envelope（v1 是 40 bytes，§7.1），給 SDK 的 prehook 不解碼就能讀（E08-D003、E04-D005–E04-D011）。
- 沒有給策略看的可用性廣播（E08-D001）。存活由 controller 依 ack／nack 處理（§3.5）。
- **行情 subject 是 `md.v1.f.{inst}.{topic}.{ticker}`（E04-D055）。** feed 對 atom 1:1（E04-D001），atom 不出現在資料面上。`inst` 是 instance 名稱（§2），一個字串，不綁 region，subject 也不另帶 region；P16 仍只定多 region 的拓撲。兩個 MD instance 持有同一個 atom 時 subject 不同，session 只訂綁定的那個 instance。版號在前段，現在是 `v1`：新舊版 conn worker 並存時，新的發在新的根，舊的繼續發舊的，平台內不做遷移（E01-D006）。這是 §1 的 C6：不相容時換 subject 根。行情 subject 不帶 venue。`topic` 是 `exchange.Topic` 的字串（§2），例如 `trade`、`aggtrade`、`orderbook_delta`、`bestquote`、`kline_<interval>`。`ticker` 是 UniversalTicker，原樣放入、不轉義：它不含 `.`（§2），也不含 `*`、`>`，所以是一個 token。
- **行情的 subject 由 MD agent 給，SDK 不自己組（E01-D006、E04-D055）。** feed 用 `FeedBinding.subject`；selector 成員用 `SelectorBinding.subject_prefix`（`md.v1.f.{inst}`）加上 `.{topic}.{ticker}`；`md.view` 是把開頭的 `md.v1.f.` 換成 `md.v1.view.`，得到 `md.v1.view.{inst}.{topic}.{ticker}`。
- **TD 的 subject 帶 instance（DECISIONS E21-D006、E21-D007、E21-D042–E21-D046）。** `td.order.{td_instance}.{api_id}`、`td.view.{td_instance}.{api_id}`、`td.evt.{td_instance}.{api_id}`。這是 C6 的破壞性變更：不保留舊 subject、不雙訂閱。升級前須停掉所有 session（#522 E21-10）。`td_instance` 不得含 `.`、`*`、`>` 或空白，部署設定載入時檢查，不合法拒絕啟動。STS 交給策略的帳號資料除 `api_id` 外加帶 `td_instance`，SDK 用它拼 subject，不自行推測。值取自該 session 的 `AccountDecl.td_instance`（E21-D005、E21-D042）。每個 `(td_instance, api_id)` 一個 account worker；同一個 `api_id` 跑在多個 instance 上時，subject 不同，請求與事件不會交錯。TD agent 把完整的 `td.order` subject 寫在 ack 的 `EntryStatus.subject`。其他語言的 SDK 同一條規則。Python SDK（lynxlinkage/mftik）另開票，本文件只寫規則，不在這一版開工。
- **`md.v1.view.{inst}.{topic}.{ticker}` 由持有該 feed 的 conn worker 服務（E04-D002、E04-D048、E04-D055）。** 保留 `inst`，同一個 subject 仍只有該 instance 裡持有這個 feed 的那一個 worker 回答。feed 進入 `wanted` 時訂閱。從清單移除或變成 `REJECTED` 時退訂並清掉 ring。在表上但不是 `TRADABLE`（`PENDING`）時保留已有的 ring 與訂閱。沒有 responder 就是沒有 worker 持有這個 feed。linger 在 agent，不在 conn worker（E04-D043、E09-D005）。
- **`md.v1.fetch.{venue}` 是無狀態服務（E04-D002、E04-D018–E04-D023、E04-D056）**，和 SYM 一樣不歸任何 agent 管。venue 是人讀的名字，與 `sym.v1.changed.{venue}.{category}` 的 venue 相同。每個 replica 只訂閱部署設定裡它連得到的 venue，queue group 的名稱是 subject。程式不選 region：本地有 responder 就由本地回答。conn worker 自己要快照時在進程內呼叫 REST reader，不經過 `md.fetch`。`limit` 是 1 到 5000，不在這個範圍回 `invalid`；超過 `KlinePage()` 時服務以 `Klines(endNs)` 從已拿到的最早一根往回翻，只回已收盤的，由舊到新。某一頁失敗就整筆失敗。回覆達到或超過 1 MiB 回 `invalid`，不送出。`Usage(resp, now)` 記下交易所回報的用量與 `ResetAt`（含同一 IP 上的 conn worker）。到 `ResetAt` 該 bucket 作廢，預先拒絕解除。達到設定的閾值就回 `rate_limited`。429 與 418 依 `Retry-After` 停送；429 沒有 `Retry-After` 就等到 `ResetAt`，兩者都沒有才用可設定的保守預設（行程預設 1 分鐘）。418 期間不送任何請求，也不探測。不排隊、不重試。閾值未設定則不因用量預先拒絕。各 venue 的真實窗口與標頭在 E4-09 到 E4-11 確認。不快取。ticker 只解活躍表；不在表裡、或 venue 與 subject 不符，回 `invalid`。`ErrUnsupported` 回 `unsupported`，其他讀取失敗回 `venue_error`。
- **TD 壞掉時下單失敗並帶原因（E08-D001、E06-D010）：** `td.order.{td_instance}.{api_id}` 沒有 responder（account worker 不在，或還沒完成 `Start`），SDK 把它當成本地拒絕 101（`ACCOUNT_OFFLINE`），什麼都沒送出。account worker 自己的本地拒絕（降級、雙向持倉、規格不合等，§7.2 的表）在 `td.order` 的回覆裡，不發到 `td.evt`。
- **`td.order` 逾時不是 1xx（E06-D005）。** 單可能已經到了交易所。SDK 把它以 `ORDER_STATUS_UNKNOWN` 交給策略，不查 `td.view`、不重送；之後這個 `client_order_id` 的 `OrderUpdate` 來了照常更新。
- **交易所沒有回答的單由 worker 主動查（E06-D005、E06-D018–E06-D028）。** 下單得到 `ErrUnknownOutcome` 時，OMS 記成 `UNKNOWN` 並在 `td.evt` 發出；撤單得到時 `status` 不變，`cancel_sent_ns` 保留（E06-D010）。一批撤單整批結果不明時，批內每張單同樣如此，各自以 cloid 查、不重送（E06-D026）。查單時點是送出時間＋這筆解析後的有效期＋時鐘誤差，在那之前不查。查到就照狀態發 `OrderUpdate`（cause `RECONCILED`），查無此單是 `REJECTED`，code 120（`NOT_PLACED`）。查詢失敗從 1 秒加倍到 30 秒並持續重試；超過 5 分鐘帳號 `DEGRADED`（reason `query_failed`），每一筆都有結論且事件連線在就回到 `READY`（E06-D022）。不重送原單。`recv_window_ms` 為 0 用 TD instance 的預設，超過交易所上限就壓到上限（E06-D020）。cloid 冪等只記這次執行的記憶體（24 小時或 10 萬筆，先到者），不持久化：內容不同回 106，內容相同回原結果（E06-D018、E06-D019）。`TradeStream` 不可用時改走 REST（E06-D024）。細節在 §6.3。
- **`td.view` 只讀本地快照（E06-D006、E06-D033）。** `Recon`（活單、持倉、餘額一份，在同一個 seq 上）與槓桿都從 account worker 的記憶體回答，不打交易所。快照還沒好也照樣回；`ViewReply` 帶 `state`、`reconciled_at_ns`、`incarnation`、快照涵蓋到的 `td.evt` seq（E06-D010），以及這個帳號的 `cancel_batch`（`Limits.CancelBatch`，E06-D031）。`Recon` 只帶活著的單，不篩 algo。
- **只支援單向持倉（E06-D007）。** `Start` 時是雙向持倉就 `INIT_FAILED`（`hedge_mode`）；執行中不檢查（E06-D016）；`Submit.params` 的 `positionSide`、`posSide`、`positionIdx` 一律以 103 拒絕。
- **TD 降級（E06-D003、E06-D022、E06-D027）。** 私有 websocket 斷線期間，`Submit` 以 102（`ACCOUNT_DEGRADED`）拒絕，`Cancel` 與 `BatchCancel` 照常走 HTTP。查單失敗超過 5 分鐘是同一個 `DEGRADED`，reason `query_failed`：新單仍是 102，撤單與查單照常；每一筆失敗中的查單都有結論、而且事件連線在，才回到 `READY`。`stream_lost` 不改寫成 `query_failed`；事件連線斷線會把 `query_failed` 改成 `stream_lost`。重連並 recon 之後，在 `td.evt` 發一則 `Recon`，之後才恢復接受新單。事件連線的計畫性換線也發一則 `Recon`（reason `RECONNECT`），但不進 `DEGRADED`，新單不中斷（E06-D035–E06-D037）。account worker 換 incarnation 之後也發一則 `Recon`。TD 的 ack 維持 `READY`。
- **第一份 `Recon` 由 SDK 自己取得（E06-D003、E06-D033）：** `OnStart` 之後，SDK 以 `td.view` 的 `ReconRequest` 取得一份，當作第一次 `OnRecon` 交給策略。
- **session worker 的 NATS 權限（E09-D006、E08-D018–E08-D022、E08-D027）。** 每個 session 一份 user JWT，由 STS agent 依 spec 簽發。清單由 `SessionPermissions` 產生：去重後排序，只列 allow，沒有 deny。
  - publish：每個綁定的 `api_id` 一條 `td.order.{td_instance}.{api_id}`、`td.view.{td_instance}.{api_id}`；每個宣告的 feed 一條 `md.v1.view.{inst}.{topic}.{ticker}`；以及 `md.v1.fetch.>`、`sym`。一期沒有 `log.sts.{session_id}`：worker 的輸出只寫進 shim 的檔案（§4.5 S4、DECISIONS E10-D015、E10-D030）。讀取不經 NATS，API 依 `AgentRecord.log_addr` 向 STS agent 要（契約 L、E14-D010）。沒有帳號就沒有 `td.order`／`td.view`。沒有 feed 就沒有 `md.v1.view`。
  - subscribe：每個宣告的 feed 一條 `md.v1.f.{inst}.{topic}.{ticker}`；每個綁定的 `api_id` 一條 `td.evt.{td_instance}.{api_id}`；以及 `_INBOX_{session_id}.>`、`sym.v1.changed.>`。沒有帳號就沒有 `td.evt`。沒有 feed 就沒有 `md.v1.f`。
  - `inst` 由呼叫端解析後傳入，函數不讀 spec 上的 `md_instance`，不連 etcd、NATS。`api_id` 的十進位、`td_instance`、MD instance、`session_id`、topic、ticker 含 `.`、`*`、`>` 或空白，或是空字串，就不簽，回 error，不轉義。`api_id` 小於等於 0 回 error（§2）。spec 含 `selectors` 時回 error，不展開。
  - 授權只在連線時做一次，訊息不帶 token。對沒綁定的帳號發 `td.order`，broker 直接拒絕。
  - 簽發時檢查 CONNECT 引數的長度（E08-D027）。natsdev 產生的 server 設定 `max_control_line` 是 262144，寫進部署用的 `nats-server.conf`（`deploy/dev` 的 compose 與 README）。檢查在 `internal/sts/issuer.SignSession`，不在 `SessionPermissions`，也不在 SDK。`SessionPermissions` 只列出 subject，不簽 JWT。server 比較的是 CONNECT 的 JSON 引數（不算動詞與 CRLF）。簽發處量的是 session 連線會送出的那一行：user JWT、nonce 簽章、client name 留空、headers 開。長度大於 262144 就拒絕這份 spec，錯誤寫明 feed 過多，JWT 不交出。auth callout 不在這一版。
- **TD agent 沒有 NATS user（E06-D039）。** 不發憑證，不 publish、不 subscribe，沒有 inbox。account worker 的憑證仍由它以 account 的簽章金鑰簽（E06-D011），那是簽發，不是它自己連線。
- **account worker 的 NATS 權限（E06-D011）。** 每個 `api_id` 一份 user JWT，由 TD agent 在 spawn 時以 account 的簽章金鑰簽，經 `tdctl.InitPayload.nats` 送進去，不放環境變數、不落檔：
  - publish：`td.evt.{td_instance}.{api_id}`、`sym`。
  - subscribe：`td.order.{td_instance}.{api_id}`、`td.view.{td_instance}.{api_id}`、`sym.v1.changed.>`、`_INBOX_td_{api_id}.>`。
  - 回答 `td.order`、`td.view` 時帶 response permission：一則、兩分鐘。
  - 一顆 worker 只服務自己的 `(td_instance, api_id)`。一個 instance 內同一個帳號只有一顆（E09-D008）；同一個 `api_id` 在別的 instance 上的 worker 走不同的 subject（E21-D006、E21-D007）。若兩顆 worker 收到同一筆請求，會送兩次，而交易所只在掛單之間檢查 `client_order_id` 唯一。
- **MD instance 的 NATS 權限（E04-D015）。** 每個 MD instance 一份 user JWT，憑證是 `MFTIKO_NATS_CREDS`：
  - publish：`md.v1.f.{inst}.>`、`sym`。
  - subscribe：`md.v1.view.{inst}.>`、`sym.v1.changed.>`、`_INBOX_md.>`。conn worker 在 Init 以 `List` 載入自己那個 venue 的活躍表，並且只訂自己的 venue：`sym.v1.changed.{venue}.>`（E04-D057）。JWT 仍是 `sym.v1.changed.>`，一個 MD instance 可以有多個 venue。通知到了，或定期 revision 比對落後時，重載該表（E02-D003、E04-D026）。
  - 回答 `md.view` 時帶 response permission：一則、兩分鐘（NATS `allow_responses` 的預設）。不能發佈到 `_INBOX.>`。
- **宣告的 MD worker 的 NATS 權限（E24-D005）。** 每次 spawn 一份 user JWT，由 md-agent 以這個 instance 的 scoped signing key 簽，經 `mdctl.InitPayload.nats` 送進去，不放環境變數、不落檔：
  - publish：`md.v1.f.{inst}.{source_id}.>`、`sym`。
  - subscribe：`md.v1.view.{inst}.{source_id}.>`、`sym.v1.changed.>`、`_INBOX_md_{source_id}.>`。
  - 回答 `md.view` 時帶 response permission：一則、兩分鐘。
  - 權限寫在 account JWT 的範本裡，`{inst}` 寫死、`{source_id}` 是 user 的名字。user JWT 自己帶權限的話，nats-server 拒絕連線。
- **md.fetch 的 NATS 權限（E04-D015、E04-D018、E04-D022、E04-D056）。** 無狀態服務，不是 MD worker（E04-D002）。每個 md.fetch instance 一份 user JWT：
  - publish：`sym`（恰好這個 subject，不是 `sym.>`）。
  - subscribe：`md.v1.fetch.>`（queue group；行程只訂部署清單裡的 `md.v1.fetch.{venue}`）、`sym.v1.changed.>`（NATS Resolver）、`_INBOX_fetch.>`。恰好 subject `md.v1.fetch` 不能訂。
  - 回答 `md.v1.fetch.{venue}` 時同樣是一則、兩分鐘，不能發佈到 `_INBOX.>`。
- **SYM 的 NATS 權限（E12-D079）。** 一份 user JWT，憑證是 `-nats-creds`（部署是 `/etc/mftiko/sym/nats.creds`），由 `mftiko-nats-dev` 以 account 的身分金鑰簽發，檔名 `creds/sym-{inst}.creds`：
  - publish：`sym.v1.changed.>`（revision 提交後的 `sym.v1.changed.{venue}.{category}`，E04-D057）。
  - subscribe：`sym`（queue group，名稱也是 `sym`）。
  - 回答 `sym` 時帶 response permission：一則、兩分鐘。不能發佈到 `_INBOX.>`。
  - SYM 不發請求，所以沒有 inbox，也不訂 `sym.v1.changed.>`。不能 publish `sym`。
- **平台 inbox 前綴（E04-D016）。** session 仍是 `_INBOX_{session_id}`（E09-D006）。平台行程是 `_INBOX_{plane}`，不含 instance：MD 是 `_INBOX_md`，md.fetch 是 `_INBOX_fetch`。TD agent 沒有 inbox（E06-D039）。account worker 一份憑證一個前綴，是 `_INBOX_td_{api_id}`，和 session 一樣（E06-D011）。同一個平面的 instance 共用前綴，一把平面憑證可以讀到該平面每一個 instance 的回覆。系統是單人使用，跨 region 取資料是設計目的，因為有些交易所鎖 region，要另一個 region 轉發。權限只開自己平面的前綴，沒有人拿到 `_INBOX.>`，也沒有人拿到 `_INBOX_td.>`。`natsx` 以 `Options.InboxPrefix` 設定這個前綴。SYM 的 user 權限留到它自己的票。
- **帳號只交易它的種類可交易的 venue（E03-D001）。** `Submit` 的商品所屬的 venue 不在帳號種類的清單裡，account worker 以 105（`VENUE_NOT_TRADABLE`）拒絕，不送出。
- **數量與價格的單位（E02-D003）。** `qty`、`filled_qty`、`Fill.qty`、`Position.size` 的單位是 `contract_value_ccy`（qty = 張數 × `contract_size`）：linear 與期權是 base，inverse 是 quote，不是張數。`quote_qty` 的單位是 quote。`price`、`avg_price`、持倉的 `entry_price` 與 `mark_price`，以及 `price_tick`，用 `price_ccy`：現貨與期貨（含 inverse）是 quote，幣本位期權是 base，U 本位期權是 quote（穩定幣）。`unrealized_pnl` 用 `settlement_asset`（契約欄位 `settle`），是損益結算幣，不是保證金幣。不是 `TRADABLE` 的商品，交易路徑拒單。見 §7.3。
- **策略只能動自己的單（E06-D002、E06-D025、E06-D033）。** 由 SDK 保證，TD 不檢查：SDK 只允許使用 spec 裡宣告給該帳號的 algo_id，`client_order_id` 由 SDK 編碼，也只把自己的單放進 `BatchCancel`；以 cloid 的 algo 欄位把 `Recon` 的活單篩成自己的。其他語言的 SDK 由 conformance 驗 cloid 版面（§9.8）。TD 不解碼 `client_order_id`；OMS 仍以 `order_id` 追蹤沒有 client id 的單。這是防呆，不是防惡意。平台不替策略撤單，STS agent 沒有 `td.order` 的權限。
- **成交發在 `td.evt`，平台內不落庫（E06-D038、E21-D001）。** account worker 發布所有 `Fill`，以及 `order` 是終態且 `filled_qty > 0` 的 `OrderUpdate`，消費者是 session worker。這些是 provisional；交易歷史由外部的 PMS 以交易所 REST 建立，PMS 從 API 取 `/accounts`、`/scopes`、`/session-records`、`/sessions`（E21-D010、E21-D011），不訂 `td.evt`。交易區間是 `[created_at, last_exit.at]`；退役的 STS 上的 session 以 `sts_retired_at` 封口；terminal 而沒有 `last_exit` 的是空區間（E21-D083）。歸屬以交易所帳號為單位：同一個 `(exchange, exch_account_uid)` 底下的不同 `api_id`，同時跑的 session 不可共用 `algo_id`（E21-D084）。走 core NATS，不用 JetStream。

### 7.1 MD

**`md.f` 的訊息 = 40-byte envelope ＋ protobuf `FeedEvent`（E08-D003、E04-D005–E04-D011）。** v1 的長度由版本決定，固定 40 bytes，payload 緊接在後面。8-byte 欄位對齊 8，little-endian。讀寫用 `encoding/binary`，不用 unsafe：NATS 的 `msg.Data` 不保證 8-byte 對齊（E04-D007）。

| offset | 長度 | 欄位 |
|---|---|---|
| 0 | 1 | `version`（uint8）。大版本，目前是 `1`。只有行情 schema 的 breaking change 才升；envelope 加欄位也算 breaking（E04-D005）。不是 `1`，讀取端拒收 |
| 1 | 7 | 保留，寫入填 0。讀取端檢查，有一個不是 0 就拒收。v1 沒有長度 byte：原本的 `len` 拿掉，不留一個必須等於 40 的 byte。保留欄位一律是 0，讀取端只檢查這一件事（E04-D006）。比 40 bytes 短的訊息拒收 |
| 8 | 8 | `md_ts_ns`（int64）：conn worker 發佈的時間，MD 主機的時鐘 |
| 16 | 8 | `conn_epoch`（uint64）。傳輸層的連續性用 `(conn_epoch, seq)`，連 prehook 丟掉的和 NATS 漏掉的都算在內；tape 與 `md.view` 也用它對齊（E04-D009）。conn worker 重啟之後繼續單調遞增，這是 conn worker 的事 |
| 24 | 8 | `seq`（uint64）：以 `(feed, conn_epoch)` 起算，同一條連線上連續；重連後從 1 重新起算。交易所自己的序號（Binance `U`／`u`／`pu`、Bybit `seq`）在 payload 裡，兩層並存（E04-D009）。`orderbook_delta` 例外：那個序號只給 `BookSync.Check`，不進 envelope，也不進 payload（E04-D025） |
| 32 | 8 | `digest`（uint64）：正規化後的 payload（不含 envelope）的 xxHash64，seed 0（E04-D010）。以後做跨連線去重。這版不去重，讀取端也不核對 digest，照讀出 |
| 40 | — | protobuf `FeedEvent` |

- 讀取端拒收長度小於 40、`version` 不是 1、或保留 byte 不是 0 的訊息。SDK 丟掉這種訊息，計入 `QueueStat.dropped`，寫 log，session 不結束（E08-D049）。
- SDK 的 prehook 只讀 `md_ts_ns`：`now − md_ts_ns > recv_window_ms` 就丟，不解碼 payload。`orderbook_delta` 例外，不進 prehook（DECISIONS E08-D003）。
- **商品在 payload 裡（E08-D065）。** subject 屬於協議，不屬於訊息：訊息剝開之後，策略只拿得到 payload。每一則 `FeedEvent` 都帶 `uid`（SYM 分配的 UID，E02-D003），payload 裡沒有 ticker 字串。conn worker 從活躍表取得 UID；`digest` 算的 payload 包含它。
- 交給策略的事件帶 `uid`、`md_ts_ns`、`conn_epoch`、`seq`，加上 `Meta.exch_ts_ns`。`digest` 留在 envelope 上。
- ring 存的是這整段 bytes（envelope ＋ payload）。`md.view` 的 tape 去掉 envelope，不帶 `digest`（E04-D035）。

```proto
// file: mftiko/md/v1/md.proto
syntax = "proto3";

package mftiko.md.v1;

import "mftiko/common/v1/common.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1;mdv1";

// seq、conn_epoch、md_ts_ns 移到 envelope（上表）。
message Meta {
  int64 exch_ts_ns = 3;
}

message FeedEvent {
  uint32 uid = 13; // 商品（E02-D003、E08-D065）。每一則行情都帶；payload 裡沒有 ticker 字串
  oneof event {
    BestQuote best_quote = 1;
    Trade trade = 2;
    AggTrade agg_trade = 3;
    Kline kline = 5;
    Ticker ticker = 6;
    Liquidation liquidation = 7;
    FundingRate funding_rate = 8;
    OpenInterest open_interest = 9;
    Greeks greeks = 10;
    MarkPrice mark_price = 11;
    OrderBookDelta order_book_delta = 12;
  }
}

message BestQuote {
  Meta meta = 1;
  double bid = 2;
  double bid_qty = 3;
  double ask = 4;
  double ask_qty = 5;
}

message Trade {
  Meta meta = 1;
  string trade_id = 2;
  double price = 3;
  double qty = 4;
  mftiko.common.v1.Side side = 5; // taker
}

message AggTrade {
  Meta meta = 1;
  string trade_id = 2;
  double price = 3;
  double qty = 4;
  mftiko.common.v1.Side side = 5;
  string first_trade_id = 6;
  string last_trade_id = 7;
  uint32 match_count = 8;
}

message Level {
  double price = 1;
  double qty = 2;
}

// orderbook_delta：本地全量 book 的增量（E04-D002、E04-D053）。qty 為 0 表示刪除該價位。
// reset 為 true 時，bids／asks 是完整的 book，取代本地狀態（conn worker 對交易所重新同步之後）。
// 晚加入的接法見 read.proto 的 md.view。
message OrderBookDelta {
  Meta meta = 1;
  repeated Level bids = 2;
  repeated Level asks = 3;
  bool reset = 4;
}

message Kline {
  Meta meta = 1;
  string interval = 2;
  int64 open_time_ns = 3;
  double open = 4;
  double high = 5;
  double low = 6;
  double close = 7;
  double volume = 8;
  optional double quote_volume = 9;
  bool closed = 10;
}

// 只有 24h 統計（E04-D001）；venue 不推的欄位不填。
message Ticker {
  Meta meta = 1;
  optional double last = 2;
  optional double open_24h = 3;
  optional double high_24h = 4;
  optional double low_24h = 5;
  optional double volume_24h = 6;
  optional double quote_volume_24h = 7;
  optional double change_pct_24h = 8;
}

message Liquidation {
  Meta meta = 1;
  mftiko.common.v1.Side side = 2; // 被平倉部位的方向
  double price = 3;
  double qty = 4;
}

message FundingRate {
  Meta meta = 1;
  double rate = 2;
  int64 next_funding_ns = 3;
  optional uint32 interval_s = 4;
}

message OpenInterest {
  Meta meta = 1;
  double open_interest = 2;
  optional double open_interest_value = 3;
}

message Greeks {
  Meta meta = 1;
  optional double delta = 2;
  optional double gamma = 3;
  optional double vega = 4;
  optional double theta = 5;
  optional double rho = 6;
  optional double mark_iv = 7;
  optional double bid_iv = 8;
  optional double ask_iv = 9;
  optional double mark_price = 10;
  optional double underlying_price = 11;
}

message MarkPrice {
  Meta meta = 1;
  double mark_price = 2;
  optional double index_price = 3;
}
```

**行情讀取（E04-D002）。** `md.view` 問持有 atom 的 conn worker，回答它記憶體裡的狀態；`md.fetch` 問無狀態服務，轉發交易所的公開 REST。

- **tape 的接法：** SDK 不自動向 `md.view` 要 tape，也不扣住 live；live 立即交付，仍走 prehook（E08-D047）。策略要歷史時自己呼叫 `Tape`。`TapePage.head` 是回覆當下這個 feed 已發佈到 `md.f` 的最新 `(conn_epoch, seq)`。策略把小於等於 `head` 的 live 當成重複，大於 `head` 的當成新的。ring 裡沒有事件時，`head` 是目前的 `conn_epoch`、seq 0。由新到舊，下一頁用 `next` 當 `before`。`since_ns` 只留 `md_ts_ns` ≥ `since_ns` 的事件，再舊就停，`more` 為假（E04-D036、E04-D037、E08-D047）。
- **ring：** 一個 feed 一個，只錄 `trade`、`aggtrade`、`liquidation`（E04-D047、E04-D049）。每個 feed 10 分鐘或 100000 筆，先到先砍；worker 合計 256 MiB，這是全部 tape 記憶體，超過就回收最舊的 64 KiB chunk（E04-D058）。大於 32 KiB 的事件改記 gap（E04-D059）。0 在 `InitPayload` 表示這些預設（§6.2）。conn worker 單一寫入。`md.view` 的讀取不拿鎖：先二分 chunk，再二分 slot，以 chunk generation 確認沒被覆蓋（E04-D050、E04-D059）。`before` 與 `since_ns` 這樣定位，再往回讀最多 `limit` 筆，到約 900 KiB 停止。讀取不掃整個 ring，也不 trim（E04-D051）。`limit` 為 0 是 1000，超過 5000 是 `invalid`（E04-D039）。重連在 ring 裡記 gap，ring 跨 `conn_epoch` 保留，seq 從 1 起（E04-D040）。`FeedEnd` 已從契約拿掉（E04-D053、E04-D054）。
- **`orderbook_delta` 的接法（E08-D057–E08-D061）：** SDK 維護本地 book（E08-D005）。快照只向 MD 的 `md.view` 要，內容是 conn worker 記憶體裡現在的窗內全本（E04-D030、E04-D041），SDK 不向交易所要。拿到的 `(conn_epoch, seq)` 是 S。等快照期間的增量留在內部緩衝，不是 hook；快照之後只套 `(conn_epoch, seq)` 大於 S、且與游標連續的。緩衝裡有洞就留下，再要一張。緩衝上限沿用 E04-D024：10000 筆或 10 秒（從這一次嘗試的第一筆起算，含等於），到了就丟掉緩衝、進行中的快照作廢、立刻再要。seq 跳號（包括 ring 丟掉的，E08-D003）或 `conn_epoch` 改變時，本地本清成未同步並重要。未同步不呼叫 `OnBook`。`not_synced` 與其他讀取失敗（逾時、沒有 responder）沿用 E04-D024 的退避：1 秒起、加倍、上限 30 秒；成功把窗口歸零；已經在退避或有快照在途，不另起一次（E04-D034、E04-D041）。`reset` 清掉本地本、標未同步、重要 `md.view`，不套這則訊息裡的檔位（E08-D061）；裝上的快照游標不得早於這次 `reset`。檔數用 `book.DefaultN`，與 MD conn worker 相同（E04-D030），不用快照的窗口大小；`BookSnapshot` 不帶檔數。tick 用這個 session 已 `Resolve` 的 `price_tick`；缺、或小於等於 0，只記日誌、不維護（E04-D033）。UID 還沒 `Resolve` 就維持未同步並記日誌，SDK 不自己問 SYM（E08-D023、E08-D059）。未同步時 `Book(uid)` 回 `(nil, false)`（E08-D060）。`OnBook` 只在已同步、這一則已經套進 book、而且 `md_ts_ns` 仍在 `recv_window_ms` 內時呼叫；太舊的 delta 仍套用、不呼叫。增量原樣轉發，窗外的檔在 `sdk/book` 套用時丟掉，視窗滑動不把丟掉的檔補回來（E04-D031、E04-D032）。book topic 只有 `orderbook_delta`（E04-D042、E04-D053）。Go 實作在 `sdk/internal/bookpath`。
- **K 線的接法：** `md.fetch` 拿最近 N 根已收盤的，再接 live 的 kline feed，以 `open_time_ns` 對齊。

```proto
// file: mftiko/md/v1/read.proto
syntax = "proto3";

package mftiko.md.v1;

import "mftiko/md/v1/md.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1;mdv1";

// ---------- md.v1.view.{inst}.{topic}.{ticker} ----------
// subject 最後一段是 UniversalTicker，原樣、不轉義（E04-D055）。NATS topic 用人讀的名字，不用 UID。
// 由持有該 feed 的 conn worker 回答（E04-D044、E04-D048）。回什麼由 subject 的 topic 決定（E04-D042）：
// trade、aggtrade、liquidation 回 tape；orderbook_delta 回現在的窗內 book（E04-D053）。
// 其他 topic 回 error = "unsupported"。沒有 responder 就是沒有 worker 持有這個 feed。

message ViewRequest {
  uint32 limit = 1;             // 只用於 tape。0 是 1000，上限 5000，超過是 invalid，不截短（E04-D039）
  optional Cursor before = 2;   // 只用於 tape：不含本身。第一頁不填（E04-D036）
  optional int64 since_ns = 3;  // 只用於 tape：只回 md_ts_ns ≥ since_ns 的事件（E04-D036）
}

// 以 (conn_epoch, seq) 的字典序比較。
message Cursor {
  uint64 conn_epoch = 1;
  uint64 seq = 2;
}

message ViewReply {
  string error = 1; // 空字串 = 成功；unsupported | not_held | invalid | not_synced
  oneof result {
    TapePage tape = 10;
    BookSnapshot book = 11;
  }
}

// 一則 tape 事件。不帶 envelope，也不帶 digest（E04-D035）。
// event 的位元組就是 ring 裡 md.f 訊息 offset 40 之後的 payload，原樣寫入，不重新編碼。
message TapeEvent {
  uint64 conn_epoch = 1;
  uint64 seq = 2;
  int64 md_ts_ns = 3;
  FeedEvent event = 4;
}

message TapePage {
  // 由新到舊（E04-D036）。
  repeated TapeEvent events = 1;
  bool more = 2;
  optional Cursor next = 3;      // 下一頁的 before。more 為假時不填
  int64 continuous_since_ns = 4; // 從這個時間起，留下的 tape 沒有 gap（E04-D040）
  repeated Gap gaps = 5;         // 這一頁涵蓋範圍內的 gap
  Cursor head = 6;               // 回覆當下這個 feed 已發佈到 md.f 的最新游標（E04-D037）
}

message Gap {
  int64 start_ns = 1; // 斷線的時間，md 主機時鐘
  int64 end_ns = 2;   // 重連完成的時間，md 主機時鐘
  Cursor last = 3;    // 斷線前最後一則。沒有發佈過則不填（E04-D040）
  Cursor first = 4;   // 重連後第一則。那則還沒進 ring 則不填（E04-D040）
}

// 這個 feed 最後套用的 (conn_epoch, seq) 的窗內 book（E04-D030、E04-D041）。窗外的檔不在這裡。
// 不支援指定歷史 seq。簿還沒同步好時 ViewReply.error 是 not_synced，不帶 book。
message BookSnapshot {
  Meta meta = 1;
  repeated Level bids = 2;
  repeated Level asks = 3;
  uint64 conn_epoch = 4;
  uint64 seq = 5;
  int64 md_ts_ns = 6;
  uint32 uid = 7; // 商品（E08-D065）
}

// ---------- md.v1.fetch.{venue} ----------
// 無狀態服務，轉發交易所的公開 REST。venue 是人讀的名字（E04-D018）。
// queue group，名稱是 subject。每個 replica 只訂閱它連得到的 venue。

message FetchRequest {
  oneof req {
    FetchKlines klines = 1;
    FetchOpenInterest open_interest = 2; // 交易所不推送、只能查詢的值（E04-D001）
  }
}

message FetchKlines {
  string interval = 2; // 正規寫法：1m、4h、1mo
  uint32 limit = 3;    // 最近 N 根已收盤的，1 到 5000；超出是 invalid。超過交易所單頁時由服務分頁（E04-D019）
  uint32 uid = 4;      // 商品（E08-D065）。subject 是 md.v1.fetch.{venue}，用人讀的名字（E04-D056）；UID 的 venue 必須是它
}

message FetchOpenInterest {
  uint32 uid = 2; // 商品（E08-D065）
}

message FetchReply {
  string error = 1; // 空字串 = 成功；invalid | unsupported | rate_limited | venue_error
  string reason = 2;
  uint32 uid = 3; // 請求的商品（E08-D065）
  oneof result {
    Klines klines = 10;
    OpenInterest open_interest = 11;
  }
}

message Klines {
  repeated Kline klines = 1; // 由舊到新，只有已收盤的
}
```

### 7.2 TD

三個 subject（E06-D010）：

- **`td.order.{td_instance}.{api_id}`**：request／reply。回覆只有兩種：`accepted` 為真，TD 收下了，接著送往交易所，不代表交易所接受；`accepted` 為假，本地拒絕，code 是 1xx，什麼都沒送出。之後的狀態一律從 `td.evt` 拿。`BatchCancel` 也一樣：回覆只說收下了，每一張單撤成或撤不成，各自是一則 `OrderUpdate`。同一個 incarnation 裡，見過的 `client_order_id` 回原本的回覆，不再送交易所（E06-D005）。account worker 完成 `Start` 之後才服務它。
- **`td.view.{td_instance}.{api_id}`**：request／reply，只讀 account worker 的記憶體（E06-D006）。從連上 NATS 起就回答，快照還沒好也照樣回，由呼叫端看 `ViewReply` 的 `state`、`reconciled_at_ns` 判斷新舊。每一則回覆都帶 `cancel_batch`（E06-D031）。`ReconRequest` 回一份 `Recon`：所有活單、持倉、餘額在同一個 `seq` 上，不篩 algo（E06-D033）。
- **`td.evt.{td_instance}.{api_id}`**：publish。一張單的每一次變化都是一則 `OrderUpdate`，拒單與撤單被拒也是；成交明細另外是一則 `Fill`。本地拒絕不發到這裡。同一張單的同一次變化只發一則：交易所的回答與私有事件都報了，worker 發佈前去重。

reject code 照抄 mftik 的分段：`0` 無；`100–199` TD 判定的拒絕，交易所上沒有這張單；`200–299` 已對照的交易所拒絕；其他值是交易所原生代碼。1xx 只列一期會碰到、有票驗收的，之後碰到新的情況再加（E06-D010）。`reason` 是給人讀的說明，程式以 code 判斷。

| code | `RejectCode` | 出現在 | 什麼時候 |
|---|---|---|---|
| 101 | `ACCOUNT_OFFLINE` | `td.order` 的回覆，由 SDK 產生 | `td.order` 沒有 responder：account worker 不在，或還沒完成 `Start` |
| 102 | `ACCOUNT_DEGRADED` | `td.order` 的回覆 | 私有連線斷線中，暫停收新單；`Cancel` 與 `BatchCancel` 照常（E06-D003、E06-D027） |
| 103 | `HEDGE_MODE` | `td.order` 的回覆 | 執行中發現帳號是雙向持倉，或 `params` 帶了 `positionSide`、`posSide`、`positionIdx`（E06-D007） |
| 105 | `VENUE_NOT_TRADABLE` | `td.order` 的回覆 | 帳號種類不能交易這個商品的 venue（E03-D001） |
| 106 | `INVALID_ORDER` | `td.order` 的回覆 | 商品不存在或不是 `TRADABLE`；數量或價格不合商品規格（tick、step、上下限）；`Submit`、`Cancel` 的 `client_order_id` 是空的（E06-D033）；`BatchCancel` 在沒有批次撤單的交易所上不能用（E06-D025） |
| 107 | `ORDER_NOT_OPEN` | `td.order` 的回覆 | 撤單的目標不是掛單：TD 不認得這張單，或它已經終結（例如撤單與成交擦身而過）。`BatchCancel` 的清單裡有一張對不到活單時，整筆是 107，什麼都不送（E06-D025） |
| 108 | `RATE_LIMITED` | `td.order` 的回覆 | `Submit` 用到 `OrderRate` 的 90%，`Cancel` 與 `BatchCancel` 用到 100%（`BatchCancel` 算一筆，不是一張），或交易所以 429、418 要求停送（E06-D009、E04-D020、E06-D021、E06-D028）。不排隊、不重試 |
| 120 | `NOT_PLACED` | `OrderUpdate`（`REJECTED`） | 主動查單後確定交易所沒有這張單（E06-D005） |

`td.order` 逾時不在表裡：它不是拒絕，是結果未知（E06-D005）。

`OrderStatus` 是單在交易所那一側的狀態（E06-D010）：

| `status` | 意思 |
|---|---|
| `PENDING_NEW` | TD 已送出下單，交易所還沒回答。TD 自己的標記，adapter 不產生 |
| `NEW` | 交易所收到請求，當下沒有拒絕；還沒上簿，之後仍可能被拒 |
| `ACCEPTED` | 在訂單簿上，還沒有成交 |
| `PARTIALLY_FILLED` | 部分成交；GTC 的剩餘仍在簿上 |
| `FILLED`、`CANCELLED`、`REJECTED`、`EXPIRED` | 終態 |
| `UNKNOWN` | 下單送出但交易所沒有回答，worker 查單之後收斂（E06-D005） |

`Balance` 的 `free`、`locked`、`prelock` 互不重疊，加總是總額（E08-D053）。`free` 是可用。`prelock` 是單已送出、交易所未確認的預扣，確認後轉入 `locked`。`locked` 是掛單凍結。三格都由 TD 填。SDK 不計算，`BalanceUpdate` 與 `Recon` 原樣覆蓋。

回覆本身就代表上簿的交易所從 `PENDING_NEW` 直接到 `ACCEPTED`。各交易所的對應：

| | `NEW` | `ACCEPTED` |
|---|---|---|
| Binance | 沒有這一步 | 回覆或私有事件的 `NEW`（撮合引擎已收下） |
| OKX | 下單回覆 `sCode` 0 | orders channel 的 `live` |
| Bybit | 下單回覆 `retCode` 0；`Created`、`Untriggered`、`Triggered` | `New` |

撤單在途不是狀態，是 `Order.cancel_sent_ns`：TD 送出撤單的時間，0 表示沒有撤單在途。撤單途中 `status` 照交易所的事件走（上簿、成交都照常更新），撤單被拒時只清掉 `cancel_sent_ns`，沒有要還原的狀態。目標單已經有撤單在途時再撤，回 `accepted`，不再送交易所。交易所自己的 pending-cancel 狀態（Binance `PENDING_CANCEL`、Bybit `PendingCancel`）是還在簿上的單：`ACCEPTED`，有成交就是 `PARTIALLY_FILLED`。

`OrderUpdate` 的 `cause` 與變化之後的 `status`：

| `OrderCause` | `status` | 什麼時候 |
|---|---|---|
| `SUBMITTED` | `PENDING_NEW` | TD 把下單送往交易所 |
| `ACKNOWLEDGED` | `NEW` | 交易所收到，當下沒有拒絕 |
| `ACCEPTED` | `ACCEPTED` | 上簿 |
| `FILLED` | `PARTIALLY_FILLED`、`FILLED` | 成交，明細在 `Fill` |
| `CANCEL_REQUESTED` | 不變 | TD 把撤單送往交易所（策略的 `Cancel`，或 `BatchCancel` 點名的每一張），設定 `cancel_sent_ns` |
| `CANCELLED` | `CANCELLED` | 撤掉了，不論誰撤的 |
| `CANCEL_REJECTED` | 不變 | 撤單被拒，清掉 `cancel_sent_ns`；`code`、`reason` 是交易所給的 |
| `REJECTED` | `REJECTED` | 交易所拒單（2xx 或原生代碼，同步或非同步），或查單後確定沒下成（120） |
| `EXPIRED` | `EXPIRED` | 交易所讓它過期，例如 IOC、FOK 沒成交的部分 |
| `OUTCOME_UNKNOWN` | `UNKNOWN` | 下單送出但交易所沒有回答（E06-D005）。撤單沒有回答時不發這則：`status` 不變，`cancel_sent_ns` 保留，同樣由 worker 查單收斂 |
| `RECONCILED` | 交易所的狀態 | recon 或主動查單之後，交易所的狀態和 TD 原本記的不同 |

進終態時一律清掉 `cancel_sent_ns`；之後才到的撤單結果不再發 `OrderUpdate`。

```proto
// file: mftiko/td/v1/td.proto
syntax = "proto3";

package mftiko.td.v1;

import "mftiko/common/v1/common.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1;tdv1";

// 一張單在交易所那一側的狀態（E06-D010）。出現在 OrderUpdate 與快照的 Order 裡。
// 撤單在途不是狀態，是 Order.cancel_sent_ns。PENDING_NEW 是 TD 自己的標記，adapter 不產生它。
enum OrderStatus {
  ORDER_STATUS_UNSPECIFIED = 0;
  ORDER_STATUS_PENDING_NEW = 1; // TD 已送出下單，交易所還沒回答
  ORDER_STATUS_NEW = 2; // 交易所收到請求，當下沒有拒絕；還沒上簿，之後仍可能被拒
  ORDER_STATUS_ACCEPTED = 3; // 在訂單簿上，還沒有成交。回覆本身就代表上簿的交易所（Binance）從 PENDING_NEW 直接到這裡
  ORDER_STATUS_PARTIALLY_FILLED = 4; // 部分成交；GTC 的剩餘仍在簿上
  ORDER_STATUS_FILLED = 5;
  ORDER_STATUS_CANCELLED = 6;
  ORDER_STATUS_REJECTED = 7; // 交易所拒單（同步或非同步），或查單後確定沒下成（REJECT_CODE_NOT_PLACED）
  ORDER_STATUS_EXPIRED = 8; // 交易所讓它過期，例如 IOC、FOK 沒成交的部分
  ORDER_STATUS_UNKNOWN = 9; // 下單送出但交易所沒有回答，worker 查單之後收斂（E06-D005）
}

// 1xx 的名字（E06-D010、PROTOCOL §7.2）。代碼欄位是 int32，因為它也帶 2xx 與交易所原生代碼；這個 enum 只替 1xx 取名。
// 101–119 是本地拒絕，什麼都沒送出，只出現在 td.order 的回覆；120 起是送出之後確定沒下成，只出現在 OrderUpdate。
// 只列一期會碰到、有票驗收的；之後碰到新的情況再加。
enum RejectCode {
  REJECT_CODE_UNSPECIFIED = 0;
  REJECT_CODE_ACCOUNT_OFFLINE = 101; // td.order 沒有 responder：account worker 不在，或還沒完成 Start。由 SDK 產生
  REJECT_CODE_ACCOUNT_DEGRADED = 102; // 私有連線斷線中，暫停收新單；Cancel 與 BatchCancel 照常（E06-D003、E06-D027）
  REJECT_CODE_HEDGE_MODE = 103; // params 帶了持倉方向鍵（E06-D007）。雙向持倉的帳號在 Start 就起不來，執行中不檢查（E06-D016）
  REJECT_CODE_VENUE_NOT_TRADABLE = 105; // 帳號種類不能交易這個商品的 venue（E03-D001）
  REJECT_CODE_INVALID_ORDER = 106; // 商品不存在或不是 TRADABLE；數量或價格不合商品規格（tick、step、上下限）；client_order_id 是空的；同一 cloid 內容不同（E06-D019）；BatchCancel 在沒有批次撤單的交易所上不能用（E06-D025）
  REJECT_CODE_ORDER_NOT_OPEN = 107; // 撤單的目標不是掛單：TD 不認得這張單，或它已經終結。UNKNOWN 可以用 cloid 撤，不回 107（E06-D023）。BatchCancel 的清單裡有一張對不到活單時，整筆是 107，什麼都不送（E06-D025）
  REJECT_CODE_RATE_LIMITED = 108; // Submit 用到 OrderRate 的 90%，Cancel 與 BatchCancel 用到 100%（BatchCancel 算一筆，不是一張），或交易所以 429、418 要求停送（E06-D009、E04-D020、E06-D021、E06-D028）。不排隊、不重試
  REJECT_CODE_NOT_PLACED = 120; // 主動查單後確定交易所沒有這張單（E06-D005）
}

// account worker 的狀態（E06-D003、E06-D006）。td.view 的回覆與 tdctl.Report 都帶它。
enum AccountState {
  ACCOUNT_STATE_UNSPECIFIED = 0;
  ACCOUNT_STATE_READY = 1;
  ACCOUNT_STATE_DEGRADED = 2; // 私有 websocket 斷線，或查單失敗超過 5 分鐘：新單以 102 拒絕，Cancel 與 BatchCancel 照常（E06-D003、E06-D022、E06-D027）
}

// ---------- td.order.{td_instance}.{api_id} ----------
// request／reply（E06-D010）。回覆只有兩種：ack（TD 收下了，接著送往交易所），或本地拒絕（1xx，什麼都沒送出）。
// 之後的狀態一律從 td.evt.{td_instance}.{api_id} 拿。

message OrderRequest {
  oneof req {
    Submit submit = 1;
    Cancel cancel = 2;
    BatchCancel batch_cancel = 4;
  }
}

message Submit {
  string session_id = 1; // 只給 log 與歸屬
  uint32 uid = 2; // 商品（E02-D003）
  mftiko.common.v1.Side side = 3;
  mftiko.common.v1.OrderType order_type = 4;
  optional double qty = 5; // 單位是 contract_value_ccy（E02-D003）：qty = 張數 × contract_size。現貨、linear、期權是 base，inverse 是 quote，不是張數
  optional double quote_qty = 6; // quote 資產的金額，單位是 quote，不是 contract_value_ccy（E02-D003）
  optional double price = 7; // 單位是 price_ccy（E02-D003）：現貨與期貨（含 inverse）是 quote；幣本位期權的權利金是 base；U 本位期權的權利金是 quote（穩定幣）
  mftiko.common.v1.TimeInForce tif = 8;
  bool reduce_only = 9;
  string client_order_id = 10; // 冪等與查單的 key。TD 當成不透明的字串，不解碼；空的是 106（E06-D033）
  // 交易所特有的參數，原樣交給 adapter。positionSide、posSide、positionIdx 一律以 103 拒絕（E06-D007）
  map<string, string> params = 11;
  // 請求有效期，毫秒（E06-D020）。0 = 這個 TD instance 的預設（部署設定，預設 5 秒）。
  // 超過交易所上限（60 秒）時 TD 壓到上限。時鐘誤差是 instance 的設定，預設 1 秒，不在這則訊息裡。
  int64 recv_window_ms = 13;
}

// 目標單已經有撤單在途（cancel_sent_ns 不是 0）：回 accepted，不再送交易所（E06-D010）。
// 只收 client_order_id。OMS 以它找到活單，送出時帶上那張單的 order_id；還沒有 order_id 才用 client_order_id（E06-D023）。
message Cancel {
  string session_id = 1; // 只給 log 與歸屬
  uint32 uid = 2;
  string client_order_id = 3; // 空的是 106（E06-D033）
  // 請求有效期，毫秒（E06-D020）。0 = 這個 TD instance 的預設（部署設定，預設 5 秒）。
  // 超過交易所上限（60 秒）時 TD 壓到上限。時鐘誤差是 instance 的設定，預設 1 秒，不在這則訊息裡。
  int64 recv_window_ms = 6;
}

// 一筆交易所的批次撤單（E06-D025）。每一筆只帶 client_order_id。TD 以它找到 OMS 裡的活單，送出時帶上那張單的 order_id（還沒有才用 client_order_id）。
// 不挑單、不分批、不排隊、不重試，也不解碼 client_order_id（E06-D033）。
// 商品取自 OMS 裡那張活單的 UID。空的 client_order_id 整筆 106；對不到活單，整筆 107；商品解不出來，整筆 106。都什麼都不送，不影響別的 BatchCancel。
// CancelBatch 為 1（交易所沒有批次撤單）是 106，不改走單筆 Cancel。長過交易所上限仍送出，交易所的拒絕原樣回報。
// 這則訊息算 OrderRate 的一筆，與 Cancel 相同可用到 100%（E06-D028）。沒有 recv_window_ms，有效期用 instance 預設。
// 回覆只說收下了；每一張單撤成或撤不成，各自是一則 OrderUpdate（E06-D010）。DEGRADED 照常，走 REST，不走 TradeStream（E06-D027）。
// 整筆結果不明時，批內每張查單（已有 order_id 用它，否則用 client_order_id），不重送（E06-D026）。cancel-on-disconnect 不接。
message BatchCancel {
  repeated BatchCancelOrder orders = 4;
}

// BatchCancel 清單裡的一張單。只收 client_order_id。
message BatchCancelOrder {
  string client_order_id = 1;
}

// td.order 的回覆（E06-D010）。
message OrderReply {
  bool accepted = 1; // 真：TD 收下了，接著送往交易所。假：本地拒絕，什麼都沒送出
  int32 code = 2; // accepted 為假時是 1xx（RejectCode）
  string reason = 3;
  string client_order_id = 4; // Submit、Cancel 的 client_order_id；BatchCancel 是空的
}

// ---------- td.view.{td_instance}.{api_id} ----------
// 只讀 account worker 的記憶體，不打交易所（E06-D006）。

message ViewRequest {
  oneof req {
    LeverageRequest leverage = 3;
    ReconRequest recon = 4;
  }
}

// 帳號的整份快照：所有活單、所有持倉、所有餘額，在同一個 ViewReply.seq 上（E06-D003、E06-D033）。
// 帳號由 subject 決定。不篩 algo：SDK 以 cloid 的 algo 欄位自己篩。
message ReconRequest {}

// 本地的槓桿快取：取自持倉的 leverage（recon 與持倉事件），持倉平掉之後仍保留；沒看過的商品回未知（E06-D006、E06-D015）。
message LeverageRequest {
  uint32 uid = 1;
}

// 快照還沒好也照樣回，不擋、不等：呼叫端看 state、reconciled_at_ns 判斷新舊（E06-D006）。
message ViewReply {
  oneof reply {
    LeverageInfo leverage = 3;
    mftiko.common.v1.Error error = 4;
    Recon recon = 5; // reason 是 RECON_REASON_REQUESTED（E06-D033）
  }
  AccountState state = 10;
  int64 reconciled_at_ns = 11; // 最近一次 recon 完成的時間；0 = 這個 incarnation 還沒完成第一次 recon
  uint32 incarnation = 12;
  uint64 seq = 13; // 這份快照已經涵蓋到的 td.evt seq：之後只要套用 seq 更大、incarnation 相同的事件
  // 這個帳號的 Limits.CancelBatch（E06-D031）。1 表示交易所沒有批次撤單，SDK 改走單筆 Cancel（E06-D025）。
  // 每一則回覆都帶，不論問的是 Recon 或槓桿。策略照這個數把一個 algo 的掛單拆成多筆 BatchCancel。
  uint32 cancel_batch = 14;
}

message LeverageInfo {
  uint32 uid = 1;
  optional double leverage = 2; // 不設 = 快取裡沒有這個商品
}

// ---------- td.evt.{td_instance}.{api_id} ----------

message AccountEvent {
  uint64 seq = 1; // 每個 incarnation 從 1 起算
  mftiko.common.v1.WorkerRef source = 2;
  oneof event {
    OrderUpdate order_update = 10;
    Fill fill = 11;
    BalanceUpdate balance_update = 14;
    PositionUpdate position_update = 15;
    Recon recon = 17;
  }
}

// 一張單的一次變化（E06-D010）。order 是變化之後的完整狀態，cause 說為什麼變。
// 拒單（交易所拒單、查單後確定沒下成）也是一則 OrderUpdate，status 是 REJECTED。
// 撤單只動 cancel_sent_ns：送出時設定（CANCEL_REQUESTED），被拒時清掉（CANCEL_REJECTED），status 都不變。
// 本地拒絕只在 td.order 的回覆裡，不發到這裡。同一個 client_order_id 的同一次變化只發一則：交易所的回答與私有事件
// 都報了，worker 發佈前去重。
message OrderUpdate {
  Order order = 1;
  OrderCause cause = 2;
  int32 code = 3; // 只有 REJECTED、CANCEL_REJECTED：2xx、交易所原生代碼，或 120（NOT_PLACED）
  string reason = 4;
}

enum OrderCause {
  ORDER_CAUSE_UNSPECIFIED = 0;
  ORDER_CAUSE_SUBMITTED = 1; // TD 送出下單 → PENDING_NEW
  ORDER_CAUSE_ACKNOWLEDGED = 2; // 交易所收到，當下沒有拒絕 → NEW
  ORDER_CAUSE_ACCEPTED = 3; // 上簿 → ACCEPTED
  ORDER_CAUSE_FILLED = 4; // 成交 → PARTIALLY_FILLED 或 FILLED；明細在 Fill
  ORDER_CAUSE_CANCEL_REQUESTED = 5; // TD 送出撤單：設定 cancel_sent_ns，status 不變
  ORDER_CAUSE_CANCELLED = 6; // → CANCELLED：策略撤的、BatchCancel、交易所撤的都是
  ORDER_CAUSE_CANCEL_REJECTED = 7; // 撤單被拒：清掉 cancel_sent_ns，status 不變
  ORDER_CAUSE_REJECTED = 8; // → REJECTED
  ORDER_CAUSE_EXPIRED = 9; // → EXPIRED
  ORDER_CAUSE_OUTCOME_UNKNOWN = 10; // 下單送出但交易所沒有回答 → UNKNOWN。撤單沒有回答時 cancel_sent_ns 保留，同樣由 worker 查單收斂（E06-D005）
  ORDER_CAUSE_RECONCILED = 11; // recon 或主動查單之後，交易所的狀態和 TD 原本記的不同（E06-D005）
}

// 一張單的狀態紀錄：OrderUpdate、Recon 共用。拒絕的原因在 OrderUpdate 上，不在這裡（E06-D010）。
message Order {
  uint32 uid = 1; // 商品（E02-D003）
  string order_id = 2;
  string client_order_id = 3;
  mftiko.common.v1.Side side = 4;
  mftiko.common.v1.OrderType order_type = 5;
  OrderStatus status = 6;
  double qty = 7; // 同 Submit.qty，單位是 contract_value_ccy（E02-D003）
  optional double quote_qty = 8; // 同 Submit.quote_qty（E02-D003）
  optional double price = 9; // 同 Submit.price，單位是 price_ccy（E02-D003）
  double filled_qty = 10; // 已成交數量，單位同 qty（contract_value_ccy，E02-D003）
  optional double avg_price = 11; // 同 Submit.price，單位是 price_ccy（E02-D003）
  int64 exch_ts_ns = 13;
  int64 td_ts_ns = 14;
  // TD 送出撤單的時間；0 = 沒有撤單在途。撤單在途是旗標，不是 status（E06-D010）。
  // 撤單被拒時清掉；撤單沒有回答時保留，由 worker 查單收斂（E06-D005）；進終態時一律清掉，之後才到的撤單結果不再發 OrderUpdate。
  int64 cancel_sent_ns = 15;
}

message Fill {
  uint32 uid = 1; // 商品（E02-D003）
  // 交易所的 trade id。WS 與 REST 必須給同一個值：落庫以 (api_id, fill_id) 去重（E06-D001）。
  string fill_id = 2;
  string order_id = 3;
  string client_order_id = 4;
  mftiko.common.v1.Side side = 5;
  double price = 6; // 同 Submit.price，單位是 price_ccy（E02-D003）
  double qty = 7; // 成交數量，單位同 Submit.qty（contract_value_ccy，E02-D003）
  double fee = 8;
  string fee_asset = 9;
  string liquidity = 10;
  int64 exch_ts_ns = 11;
}

// 餘額。free、locked、prelock 互不重疊，加總是總額，三格都由 TD 填（E08-D053）。
// SDK 不計算：BalanceUpdate 與 Recon 原樣覆蓋。
message Balance {
  string asset = 1;
  double free = 2; // 可用
  double locked = 3; // 掛單凍結
  // 單已送出、交易所未確認的預扣；確認後轉入 locked。
  double prelock = 4;
}

// 一期只支援單向持倉，size 帶號：負的是空（E06-D007）。
message Position {
  uint32 uid = 1; // 商品（E02-D003）
  double size = 2; // 持倉數量，單位同 Submit.qty（contract_value_ccy，E02-D003）
  optional double entry_price = 3; // 同 Submit.price，單位是 price_ccy（E02-D003）
  optional double mark_price = 4; // 同 Submit.price，單位是 price_ccy（E02-D003）
  optional double unrealized_pnl = 5; // 損益結算幣 settlement_asset（欄位 settle），不是保證金幣（E02-D003）
  optional double leverage = 6;
}

message BalanceUpdate {
  repeated Balance balances = 1;
}

message PositionUpdate {
  repeated Position positions = 1;
}

// 帳號狀態的整份快照（DECISIONS E06-D003、E06-D004、E06-D033）：td.evt 推的，或 td.view 的 ReconRequest 問到的。
// SDK 把它交給策略的 OnRecon：open_orders 由 SDK 以 cloid 的 algo 欄位篩成自己宣告的 algo_id，positions、balances 原樣給。
// 和其他事件共用 seq；策略整份換掉自己的狀態，之後的事件照常疊上去。
message Recon {
  uint32 incarnation = 1;
  ReconReason reason = 2;
  repeated Order open_orders = 3;
  repeated Position positions = 4;
  repeated Balance balances = 5;
  int64 as_of_ns = 6;
}

enum ReconReason {
  RECON_REASON_UNSPECIFIED = 0;
  RECON_REASON_RECONNECT = 1; // 私有 websocket 重連並 recon 之後
  RECON_REASON_INCARNATION = 2; // account worker 換了 incarnation：被重新拉起之後的第一次 recon（E06-D004）
  RECON_REASON_REQUESTED = 3; // td.view 的 ReconRequest 的回覆，不在 td.evt 上（E06-D033）
}
```

### 7.3 SYM

照 mftik 的 symbol plane（DECISIONS E02-D001、E02-D002）。SYM 是商品資料的權威：交易所怎麼寫一個商品、它的交易限制是什麼。翻譯是查表，不是字串轉換。

- **不是 agent。** 每個 region 部署，NATS queue group，任何 replica 都能回答；沒有 lease、fencing。只有 SYM 寫。listing 預定分兩張表，看狀態還會不會變（E02-D003，enum 仍暫定）：活躍表是 `PRELISTING`、`TRADABLE`、`HALTED`、`SETTLING`、`UNKNOWN`，Resolver 與熱路徑只讀它，只有 `TRADABLE` 可交易；終結表是 `EXPIRED`、`DELISTED`，狀態不再變，給歷史查詢（舊成交、持倉、依 UID 或 ticker 反查），不再刷新，可以歸檔。兩張表的主鍵都是 UID，合在一起唯一。UID 是 SYM 分配的隨機整數，永不重用，不是單調序號，跟列一起持久化。列進了終結狀態就從活躍表搬到終結表，UniversalTicker 與 UID 都不變。`symbol_filter` 也分活躍表與終結表，跟列一起搬。同一個 ticker 下架再上市是新的 UID。E2-03 的 `migrations/0002_symbol` 已拆成 `symbol_active` 與 `symbol_terminal`，主鍵是 uid；`symbol_filter_active`、`symbol_filter_terminal` 跟列一起搬。活躍表的 `venue`、`category` 是從 `universal_ticker` 生成的欄位，`UNIQUE (venue, category, exch_ticker)` 與 `universal_ticker` 唯一只在活躍表。
- **刷新的單位是 `(venue, category)`。** 每個單位一個來源（adapter 的 `PublicREST.Listing`），各自刷新，一個 venue 掛了不影響其他。這次沒出現的列標成 `DELISTED`，只在同一個 `(venue, category)` 裡判斷：現貨的刷新不會讓 perp 下架。`EXPIRED` 或 `DELISTED` 都搬進終結表，之後不再刷新。ticker 字串與 UID 都不變。分頁的 listing 要讀完才算數，讀一半就當失敗。預設每小時一次，也可以 `RefreshRequest`。
- **使用者是 STS 的 session worker、TD 的 account worker，以及 MD 的 conn worker 與 md.fetch。外部的 PMS 與 mftiko 共用 SYM（E21-D009）。mftiko 以外的服務也可以經 gRPC 查（契約 S，本節末，E22-D001）。MD agent、TD agent 與 API 不查（E02-D002）。**
- **啟動時載入活躍表，之後跟著變更重載（E02-D003）。** 進程啟動時，以 `ListRequest` 把用得到的每個 `(venue, category)` 的未終結列分頁讀進記憶體，每頁最多 500 筆，壓在 NATS 的 1 MiB 以下。分頁是 offset＋limit。翻頁之間列可能搬表或新上市，跨頁不一致可以接受（§10 P13）。Resolver 與熱路徑只查這份記憶體，不打 SYM，也不讀終結表。歷史查詢（舊成交、持倉、依 UID 反查）才讀終結表。MD 的 conn worker 只讀活躍表；ticker 離開活躍表就不訂。SYM 在 revision 推進並 commit 之後發變更通知；收到的進程重載那個 `(venue, category)` 的活躍列。subject 與訊息見下方「變更通知」。`GetRequest` 是 session worker 與 account worker 載入時把 ticker 解成 UID 的那一次。MD 的 feed 維持 `topic.UniversalTicker`，由 conn worker 在活躍表裡對 ticker 查。`GetByUidRequest` 是之後 session worker、account worker 用 UID 拿欄位；`ReverseRequest` 把交易所寫法換回 listing（回覆帶 UID）。三者都留著，給載入、熱路徑找不到、或要查終結列時用。
- **誰載入什麼（E02-D002）：**
  - session worker：SDK 在啟動時載入 spec 裡用到的 venue，讓策略拿到 tick、qty step 這類 filter 做下單取整。權限見 §7 的 `sym`。
  - MD agent 不載表、不查 SYM。它把 `topic.UniversalTicker` 放上 conn worker。selector 的成員仍是後續。
  - conn worker：Init 載入自己那個 venue 的活躍表，推出 atom。事件上蓋 feed 的 ticker。subject 是 `md.v1.f.{inst}.{topic}.{ticker}`，用人讀的名字，不用 UID，ticker 原樣、不轉義（E04-D055）。只訂自己 venue 的 `sym.v1.changed.{venue}.>`（E04-D057）。
  - account worker：載入帳號種類可交易的 venue。私有事件帶回交易所的寫法，反查得到 UID。
  - TD agent 不載表、不查 SYM。它不訂 `td.evt`，也不落庫（E06-D038、E06-D039）。
  - PMS（外部）：把 `/scopes` 的商品 UID 轉成交易所寫法；已經下架的以 `include_inactive` 查終結表（E21-D009）。權限只要 publish `sym`、subscribe `sym.v1.changed.>` 與自己的 inbox。
  - md.fetch：載入它服務的 venue。

**幣與數量（E02-D003）。** `contract_value_ccy`、`price_ccy`、`settlement_asset` 由 adapter 從交易所的原生欄位填（例如 OKX 的 `ctValCcy`、Deribit 期權的 `quote_currency`），下游不推導。不沿用 mftik 的 `reservations.is_linear_margin`，也不為 Deribit 開特例。`SymbolInfo` 帶 `contract_value_ccy` 與 `price_ccy`；結算欄位仍叫 `settle`，不另開 `settlement_asset`。

`contract_value_ccy` 是 qty 的單位。qty = 張數 × `contract_size`，以它計：linear 是 base，inverse 是 quote，期權是 base（標的）。inverse 的 qty 是 quote，不是張數。平台上的 qty 已經是這個乘積。現貨沒有張數，qty 是 base。

`price_ccy` 是 price、`price_tick`、權利金的單位。現貨與期貨（含 inverse）是 quote；幣本位期權是 base；U 本位期權是 quote（穩定幣）。

`settlement_asset` 是損益結算幣，不是保證金幣。mftik 在這裡語意不一致：Binance 的 listing 填 `marginAsset`，Bitget 直接寫成 quote，這裡不沿用。`unrealized_pnl` 以它計。

幣本位／U 本位只給顯示與分組：入庫的合約與期權，`settlement_asset == base` 是幣本位，否則是 U 本位。交易路徑不依賴這個標籤。

| 類 | contract_value_ccy | price_ccy | settlement_asset | qty |
|---|---|---|---|---|
| linear | base | quote | quote | base（張數 × `contract_size`） |
| inverse | quote | quote | base | quote（張數 × `contract_size`），不是張數 |
| U 本位期權 | base（標的） | quote（穩定幣，權利金） | quote | base（張數 × `contract_size`） |
| 幣本位期權 | base（標的） | base（權利金） | base | base（張數 × `contract_size`） |
| quanto | 不入庫 | 不入庫 | 既不是 base 也不是 quote | 不入庫。需求 `REJECTED` |

資產代碼一律大寫。別名表（例如 `XBT` → `BTC`）在 `contract/symbol`，只由 SYM 套：adapter 傳原生代碼，不自行改名。各 venue 的別名在做 venue integration 時補進這張表。順序固定：SYM 在 `Validate` 之前先大寫並套別名，再做 quanto 判斷，再推 ticker。交易所拼法留在 `exch_ticker`（Bitmex 的 `XBTUSDT` 入庫為 `Bitmex_Spot_BTCUSDT`）。`USD`、`USDC`、`USDT` 不合併，不進別名表。報價 USD、結算 USDC 是 quanto，一期不入庫，需求 `REJECTED`，這是刻意的。

strike 先依 `spell_strike` 正規化，再推 ticker。整數去掉尾端的小數零，`6400.0` 與 `6400` 是同一個 ticker；有小數的把小數點寫成 `D`（§2）。

`qty_step`、`min_qty`、`max_qty` 與 qty 同一個單位（`contract_value_ccy`）。`price_tick` 用 `price_ccy`。

quanto（`settlement_asset` 既不是 base 也不是 quote）不入庫。解析不到就是 `REJECTED`（§3.4）。

**狀態（暫定）。** 契約的狀態是 `SymbolStatus`，不再是 `bool active`：`PRELISTING`、`TRADABLE`、`HALTED`、`SETTLING`、`EXPIRED`、`DELISTED`、`UNKNOWN`，再加上 proto 零值 `SYMBOL_STATUS_UNSPECIFIED`（非法、不可交易、不入庫）。完整列舉還沒定案。交易路徑只接受 `TRADABLE`，其他狀態拒單。之後新增 enum 值不會讓原本不可交易的變成可交易。交易所的原生狀態對不上，記成 `UNKNOWN`，不可交易；各 venue 的對照在做 venue integration 時補。活躍表的 CHECK 是 `PRELISTING`、`TRADABLE`、`HALTED`、`SETTLING`、`UNKNOWN`；終結表是 `EXPIRED`、`DELISTED`。

分表跟著這個暫定的切法：活躍表是 `PRELISTING`、`TRADABLE`、`HALTED`、`SETTLING`、`UNKNOWN`；終結表是 `EXPIRED`、`DELISTED`。Resolver 與熱路徑只讀活躍表。終結列狀態不再變，不再刷新，可以歸檔；搬過去時 ticker 字串與 UID 都不變。表已拆（E2-03）。

**UID（E02-D003）。** UniversalTicker 只出現在人寫的設定與 spec。STS 的 session worker、TD 的 account worker 載入時，`GetRequest` 把 ticker 解成 UID。之後這兩個 worker 傳 UID，要 base、filter、狀態時用 `GetByUidRequest` 查。TD agent 不查 SYM。MD 的 feed 維持 `topic.UniversalTicker`，conn worker 在活躍表裡對 ticker 查，不把 feed 解成 UID；`md.f` 的 payload 帶那一列的 UID（E08-D065）。UID 由 SYM 分配，是隨機整數：唯一、永不重用，不是單調序號，也不是 Postgres sequence。它是兩張表的主鍵，跨表唯一，跟列一起持久化，所以重啟與重載都不改它。搬到終結表不換 UID。同一個 ticker 下架再上市拿新的 UID，舊資料仍指著舊的。碰撞時 SYM 重試。`symbol_filter` 也分活躍表與終結表，終結時跟列一起搬。`List` 以 offset＋limit 分頁，跨頁不一致可以接受。selector 沒有 UID；`Universe.current` 是 selector，尚未定，不在這一條。契約型別是 `uint32`，範圍 `1..4294967295`（`1..2^32-1`），0 非法（§10 P13）。Postgres 欄位是 `bigint`，`CHECK (uid BETWEEN 1 AND 4294967295)`。E2-03 已落表並抽號。E2-05 的進程內 Resolver 是例外，只給測試與開發，而且來源必須是 exchangetest：它自己發 UID，這種 UID 不落庫，也不跨進程或跨平面傳。它不保留終結表，所以 `include_inactive` 不會多查出列。真實 venue 仍等 SYM 分配的 UID。`sym` 由 SYM 以 queue group 回答 Get、GetByUid、List、Reverse、Refresh、Revisions（E2-08、E2-09）。成功是 `Reply` protobuf。`invalid`、`not_found`、`unavailable` 是 natsx 的 error reply（option A）：訊息是這三個字，接著 `: ` 與原因，原因寫出欄位、值與為什麼，不填 `Reply.error`。NATS subject 用人讀的名字，不用 UID，拼法見 §7 與 E04-D055：`md.v1.f.{inst}.{topic}.{ticker}`。策略 API 以 UID 為商品身分，ticker 只在 `Resolve` 出現（E08-D004，P15）。`td.order` 已是 UID（E06-D010）；需求項目、selector 成員這一版仍是 ticker 字串。

**查詢（E2-08，已定）。** Get、GetByUid、List、Reverse 的 `include_inactive` 預設 false，只讀活躍表；設了才含終結表。同一個 ticker 或交易所拼法同時在兩張表時回活躍列，下架再上市會同時存在。只有終結列、而且多於一列時，取 `updated_at_ns` 最大者，再取 uid 最大者。Reverse 在 `include_inactive` 為 true、且活躍表沒有這一列時，回終結列原本的 uid，不另配。`List` 的 `limit` 為 0 是 500，大於 500 是 `invalid`（`limit 600 exceeds max 500`），不截成 500。一頁的 protobuf 達到或超過 1 MiB 是 `unavailable`（`page of N rows is X bytes, exceeds 1 MiB limit; lower limit`），不改成較短的一頁。`RefreshResult` 的三個 map 以 `venue/category` 為 key。一個行程的 `-feeds` 決定它刷新哪些 feed；讀取查整庫，所以任一 replica 答案相同。文法正確、庫裡沒有列的 venue，List 是空清單（`total` 0），不是 `not_found`。Refresh 一個這個行程沒有的 canonical venue 是 `invalid`（`venue Okx is not refreshed by this process`）。venue 拼法不合文法是 `invalid`（`venue "bybit" is not canonical, use "Bybit"`）。`uid` 0 是 `not_found`（`uid 0 not found; 0 is not a valid uid`）。業務錯誤的原因都寫出欄位、值與為什麼，例如 `ticker Bybit_Spot_NOSUCH not found in active table (include_inactive=false)`、`uid 123 not found in active table (include_inactive=false)`。

**變更通知（P7，已定）。** revision 在同一個交易裡推進並 commit 之後，SYM 才發 `sym.v1.changed.{venue}.{category}`（E04-D057）。內容是 `Changed`：`venue`、`category`、`revision`。沒有推進就不發。Insert 與 Move 一定推進；Refresh 只有這次 feed 有寫入才推進。venue 與 category 是人讀的名字，不用 UID，不帶 `inst`。conn worker 只訂自己的 venue。經 NATS 的 Resolver 只以 `List`（`include_inactive` 為 false）分頁載入活躍表，索引與進程內 Resolver 相同：UID → `Info`、ticker → UID、`ExchKey` → UID。重載整份換上，讀取端不會看到混在一起的兩份快照。商品搬到終結表之後，新快照裡就沒有它。`include_inactive` 的 Get、GetByUid、Reverse 直接問 SYM，不進這份快取。漏收時，客戶端約每 5 分鐘以 `RevisionsRequest` 取回每張表的 revision，和自己載入的比；NATS 重連時也比一次。遠端比本地新，或這張表還沒載入過，就重載。`RevisionsRequest` 是空訊息，成功是 `RevisionList`。session 的 subscribe 加上 `sym.v1.changed.>`（E09-D006）。

```proto
// file: mftiko/sym/v1/sym.proto
syntax = "proto3";

package mftiko.sym.v1;

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1;symv1";

// ---------- sym ----------
// Served by SYM (queue group, any replica answers). Read-only except Refresh.

message Request {
  oneof req {
    GetRequest get = 1;
    ListRequest list = 2;
    ReverseRequest reverse = 3;
    RefreshRequest refresh = 4;
    GetByUidRequest get_by_uid = 5;
    RevisionsRequest revisions = 6;
  }
}

// Spec 與設定載入的邊界（E02-D003）：人寫的 UniversalTicker 在這裡解成 UID。
// 平面之間不走這條，它們已經持有 UID，用 GetByUidRequest。
// One instrument by exact ticker: a single row, never a venue table.
message GetRequest {
  string universal_ticker = 1;
  bool include_inactive = 2; // E02-D003：預設只讀活躍表。設了才讀終結列（EXPIRED、DELISTED），給歷史查詢。Resolver 與熱路徑不設。表是 symbol_active 與 symbol_terminal
}

// 系統內部的查詢（E02-D003）。STS、TD、MD 持有 UID，用它拿這一列的欄位。
// 預設只讀活躍表；include_inactive 才含終結表。0 不是合法 UID，查詢是 not_found。
message GetByUidRequest {
  // 契約型別 uint32，範圍 1..4294967295（1..2^32-1），0 非法（PROTOCOL §10 P13）。
  // Postgres 欄位是 bigint，CHECK (uid BETWEEN 1 AND 4294967295)。
  uint32 uid = 1;
  bool include_inactive = 2; // 同 GetRequest.include_inactive（E02-D003）
}

// One (venue, category) table, paged by offset and limit. limit 0 means 500; a limit above
// 500 is invalid, not clamped. A page whose protobuf reaches 1 MiB is unavailable, not a
// shorter page, so offset and limit stay what the caller sent. A row may move or appear
// between pages; that inconsistency is accepted (E02-D003, PROTOCOL §10 P13).
message ListRequest {
  string venue = 1;
  string category = 2;
  uint32 limit = 3; // 0 means 500; above 500 is invalid
  uint32 offset = 4;
  bool include_inactive = 5; // 同 GetRequest.include_inactive（E02-D003）
}

// The venue's spelling -> the listing. Callers keep SymbolInfo.uid (E02-D003). Category is required:
// on a unified-account venue the spelling alone is ambiguous (Bybit's spot and linear "BTCUSDT").
// include_inactive defaults to the active table. Set it to fall through to the terminal table
// when the active table has no match; the uid is the one stored on that row. When both tables
// match, the active row wins (a delist followed by a relist).
message ReverseRequest {
  string venue = 1;
  string category = 2;
  string exch_ticker = 3;
  bool include_inactive = 4; // 同 GetRequest.include_inactive（E02-D003）
}

// Re-pull one venue's listings now, or every venue when venue is empty.
message RefreshRequest {
  string venue = 1;
}

// A success is this message: result is set, and error and reason stay empty.
// invalid, not_found and unavailable are not this message. They are a natsx
// error reply (option A). The text is that word, then ": " and a reason that
// names the field, the value, and why.
message Reply {
  string error = 1; // unused; business errors use the natsx error reply
  string reason = 2; // unused
  oneof result {
    SymbolInfo info = 10;     // get, get_by_uid, reverse
    SymbolList list = 11;     // list
    RefreshResult refresh = 12;
    RevisionList revisions = 13;
  }
}

// Every (venue, category) revision. A client that may have missed
// sym.v1.changed compares these with the revision it loaded (P7, E04-D057, PROTOCOL §7.3).
message RevisionsRequest {}

// One table's revision, as stored after the commit that advanced it.
message TableRevision {
  string venue = 1;
  string category = 2;
  int64 revision = 3;
}

message RevisionList {
  repeated TableRevision tables = 1;
}

// Published on sym.v1.changed.{venue}.{category} after that table's revision
// commits (P7, E04-D057). Venue and category are the human-readable names, not a UID.
// SYM has no inst. A conn worker subscribes only its own venue.
message Changed {
  string venue = 1;
  string category = 2;
  int64 revision = 3;
}

// 交易狀態（E02-D003）。列舉仍暫定。UNSPECIFIED 是 proto 的零值，非法且不可交易。
// 只有 TRADABLE 可交易。交易所原生狀態對不上時記 UNKNOWN，不可交易。
// 之後新增的值不會讓原本不可交易的變成可交易。
// 活躍表：PRELISTING、TRADABLE、HALTED、SETTLING、UNKNOWN。
// 終結表：EXPIRED、DELISTED。搬過去時 ticker 與 uid 都不變。
enum SymbolStatus {
  SYMBOL_STATUS_UNSPECIFIED = 0;
  SYMBOL_STATUS_PRELISTING = 1;
  SYMBOL_STATUS_TRADABLE = 2;
  SYMBOL_STATUS_HALTED = 3;
  SYMBOL_STATUS_SETTLING = 4;
  SYMBOL_STATUS_EXPIRED = 5;
  SYMBOL_STATUS_DELISTED = 6;
  SYMBOL_STATUS_UNKNOWN = 7;
}

message SymbolInfo {
  string universal_ticker = 1; // 給人看的字串。系統內部用 uid（E02-D003）
  string exch_ticker = 2;
  string base = 3;
  string quote = 4;
  optional double contract_size = 5; // 一張的面值。qty = 張數 × 此值，單位是 contract_value_ccy：linear 與期權是 base，inverse 是 quote（E02-D003）
  optional string settle = 6; // 損益結算幣（settlement_asset），不是保證金幣。空 = 現貨。quanto（既不是 base 也不是 quote）一期不入庫（E02-D003）
  int64 expiry_ns = 7; // 0 = does not expire
  optional double strike = 8; // ticker 裡的拼法由此值的最短十進位表示推出（spell_strike，E02-D003、E00-D008）：6400.0 與 6400 是同一個值
  string option_type = 9; // C | P | ""
  SymbolStatus status = 10; // 暫定（E02-D003）。UNSPECIFIED 非法、不可交易。只接受 TRADABLE。對不上的是 UNKNOWN，不可交易。之後加 enum 值不會讓原本不可交易的變成可交易。活躍表是 PRELISTING、TRADABLE、HALTED、SETTLING、UNKNOWN；終結表是 EXPIRED、DELISTED，搬過去時 ticker 與 uid 都不變。列舉仍暫定，契約已用這個 enum。表已拆成 symbol_active 與 symbol_terminal
  // name -> bound. A key with an absent value: the venue publishes the restriction, no bound.
  // price_tick is price_ccy; qty_step, min_qty, max_qty are contract_value_ccy (E02-D003).
  map<string, Bound> filters = 11;
  int64 updated_at_ns = 12;
  // SYM 分配的隨機整數：跨活躍表與終結表唯一、永不重用，跟列持久化，不是單調序號（E02-D003）。
  // 重啟與重載不改它。下架再上市是新的 UID。碰撞時 SYM 重試。
  // 契約型別 uint32，範圍 1..4294967295（1..2^32-1），0 非法（PROTOCOL §10 P13）。
  // Postgres 欄位是 bigint，CHECK (uid BETWEEN 1 AND 4294967295)。
  // SQL 的兩張表以 uid 為主鍵（migrations/0002_symbol）。
  uint32 uid = 13;
  // qty 的單位（E02-D003）。adapter 從交易所原生欄位填，下游不推導。linear 與期權是 base，inverse 是 quote。
  // 現貨可以留空；入庫時存成 base。
  string contract_value_ccy = 14;
  // price、price_tick 與權利金的單位（E02-D003）。adapter 填。現貨與期貨（含 inverse）是 quote；
  // 幣本位期權是 base；U 本位期權是 quote。現貨可以留空；入庫時存成 quote。
  string price_ccy = 15;
}

message Bound {
  optional double value = 1;
}

message SymbolList {
  repeated SymbolInfo symbols = 1;
  uint32 total = 2;
}

message RefreshResult {
  map<string, uint32> refreshed = 1;   // venue/category -> instruments seen
  map<string, uint32> deactivated = 2; // venue/category -> rows marked inactive
  map<string, string> failed = 3;      // venue/category -> reason
}
```

**對外的 gRPC（契約 S，定案，E22-D001–E22-D016）。** mftiko 以外的服務經 gRPC 查 SYM。內部平面仍走上面的 `sym` subject。同一個 SYM 進程同時服務兩者，共用同一份邏輯層與資料（E22-D002、E22-D012）。

- **服務。** `mftiko.sym.v1.SymService`，檔案是 `sym/v1/service.proto`（下方）。`Get`、`GetByUid`、`List`、`Reverse`、`Revisions` 的請求就是上面的 `GetRequest` 等，語意與 `sym` 相同：`include_inactive`、活躍列優先、`limit` 0 是 500 而大於 500 是 `invalid`、一頁達 1 MiB 是 `unavailable`、uid 0 是 `not_found`（E22-D010）。回覆各包一層 `…Response`。沒有 Refresh（E22-D008）。
- **傳輸。** gRPC over HTTP/2。預設 h2c 明文；設了 TLS 憑證就是 TLS。`mftiko-sym` 以 `-grpc-addr` 開，預設不開。契約只承諾 gRPC；connect 也接受 Connect 協議與 gRPC-Web，只拿來除錯，所以同一個 port 也收 HTTP/1.1（E22-D005）。另外提供 `grpc.health.v1` 與 reflection（`grpc.reflection.v1` 與 `v1alpha`）。
- **請求大小。** 一則請求訊息最多 64 KiB，超過是 `ResourceExhausted`。回覆的上限是上面的 1 MiB 規則（E22-D010）。
- **認證。** `SymService` 與 reflection 的每個 RPC 都帶 `authorization: Bearer <token>`，`Bearer` 不分大小寫。token 由 `-grpc-token-file` 設定，一行一個 `name token`。沒帶或不符是 `Unauthenticated`，status message 是 `bearer token required` 或 `invalid bearer token`（E22-D007）。`grpc.health.v1` 不驗 token，服務名是空字串或 `mftiko.sym.v1.SymService`；關閉時兩者都先轉 `NOT_SERVING`（E22-D014）。
- **錯誤。** `invalid` 是 `InvalidArgument`，`not_found` 是 `NotFound`，`unavailable` 是 `Unavailable`；context 取消或逾時是 `Canceled`、`DeadlineExceeded`。status message 與 `sym` 的錯誤回覆是同一串：代碼、`: `、原因。客戶端依 status code 判斷，不比對原因的文字（E22-D004）。解不開的請求是 `InvalidArgument`，由框架回。三種業務錯誤以外的失敗是 `Internal`，訊息只有 `internal error`，原因只進 SYM 的 log。
- **變更串流。** `WatchChanges` 是 server streaming。第一則是 `snapshot`：符合過濾的每張表目前的 revision；之後每次 revision commit 一則 `changed`，內容同 `sym.v1.changed.{venue}.{category}` 的 `Changed`。
  - 不論 commit 發生在哪個 replica，接在任一個 replica 的串流都收得到：來源是 Postgres 的 NOTIFY，不是 commit 的那個進程（E22-D009）。
  - 同一張表送出的 revision 只增不減。沒有 resume token：重連就拿一份新的 `snapshot`，客戶端拿它跟自己載入的比，取代 `Revisions` 的定期比對。
  - 跟不上的串流（緩衝 256 則）以 `ResourceExhausted` 關閉，訊息是 `watch fell behind; open a new watch for a new snapshot`。SYM 關閉時以 `Unavailable`（`unavailable: change stream stopped`）關閉。兩者都是重連拿新的 `snapshot`（E22-D015）。
  - `venue` 空是每個 venue，`category` 空是該 venue 的每個 category。`venue` 空而 `category` 不空是 `invalid`（`invalid: category "Spot" needs a venue`）；venue 與 category 的拼法同查詢。
- `sym.v1.changed.*` 仍由 commit 的那個 replica 發，C6 不變。

```proto
// file: mftiko/sym/v1/service.proto（定案，E22-D006、E22-D016）
syntax = "proto3";

package mftiko.sym.v1;

import "mftiko/sym/v1/sym.proto";

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1;symv1";

// 對外的 SYM（契約 S）。語意與 NATS 的 sym subject 相同：同一組請求、同一組業務錯誤。
service SymService {
  rpc Get(GetRequest) returns (GetResponse);
  rpc GetByUid(GetByUidRequest) returns (GetByUidResponse);
  rpc List(ListRequest) returns (ListResponse);
  rpc Reverse(ReverseRequest) returns (ReverseResponse);
  rpc Revisions(RevisionsRequest) returns (RevisionsResponse);
  // 第一則是 snapshot，之後每次 revision commit 一則 changed。
  rpc WatchChanges(WatchChangesRequest) returns (stream WatchChangesResponse);
}

message GetResponse { SymbolInfo info = 1; }
message GetByUidResponse { SymbolInfo info = 1; }
message ListResponse { SymbolList list = 1; }
message ReverseResponse { SymbolInfo info = 1; }
message RevisionsResponse { RevisionList revisions = 1; }

message WatchChangesRequest {
  string venue = 1;    // 空 = 每個 venue
  string category = 2; // 空 = 該 venue 每個 category；venue 空時必須空
}

message WatchChangesResponse {
  oneof event {
    RevisionList snapshot = 1; // 第一則：符合過濾的每張表目前的 revision
    Changed changed = 2;       // 之後每次 commit
  }
}
```

## 8. artifact（E09-D002、E09-D004）

三種 worker 都從 artifact 起（DECISIONS E09-D002）：策略 artifact（STS 的 session worker），以及這個 repo 的 conn worker、account worker 由 CI 打包的 artifact。它們是同一個格式的 OCI image，只當打包格式用，不跑容器，manifest 的 `kind` 區分種類。資料 artifact（§8.4）放在同一個 registry，用另一種 mediaType。

### 8.1 結構

| OCI 物件 | 內容 |
|---|---|
| image manifest | 各層的 digest；`config.mediaType` 是 `application/vnd.mftiko.worker.config.v1+json`，三種 worker 共用 |
| config blob | 下面的 mftiko manifest（JSON） |
| 層 | Go 策略，以及其他用 `mftiko-pack` 打包的單一 binary 策略（例如 Rust）：一層，`bin/strategy`。其他語言由該語言的 SDK 決定，例如 Python：runtime 層（解譯器與 SDK）、依賴層（`site-packages/`）、策略層（`app/`）。MD、TD：一層，`bin/worker` |

策略的 image digest 就是 `StrategyRef.code`。同一個 session 重拉仍用這一個，不改拿 registry 上的最新；拉取一律用 digest，不用 tag（DECISIONS E09-D011）。tag 仍可供人查找。API 列出一個 allow 內的 repository 的 tag，並把 tag 解析成 digest（E09-D034、E10-D056、E10-D121）。建立 session 時讀 manifest、檢查 kind 是 strategy，再把 digest 寫入 `StrategyRef.code`，repository 寫完整路徑（E10-D118–E10-D120、E10-D122）。STS 的拉取仍只用 digest，不用 tag。

策略 image 與資料 artifact 的 host 取自完整路徑，所有 region 仍共用同一套帳密檔（E10-D122、E10-D125；E09-D010 的單一 registry 留給 MD、TD）。帳密檔是一份 Docker config.json，以 oras-go 內建的 credentials 依 host 讀取，basic 與 token 交換都支援；沒有該 host 就匿名；帳密不進 etcd、不進 spec（E09-D033、E10-D123）。`plain_http_hosts` 列出走 http 的 host，給 dev 的 registry:2（E10-D124）。推拉用 oras-go v2（E09-D009）。

conn 與 account 的發布見 [release.md](release.md)（E09-D085–E09-D090）。推 `v*` tag，或在該 tag 上 `workflow_dispatch`，把 `linux/amd64` 的靜態 `bin/worker` 推到 `ghcr.io/bullionbear/` 的 `mftiko-md-conn` 與 `mftiko-td-account`，tag 是該 git tag 與 `latest`。workflow 只用 `GITHUB_TOKEN` 的 `packages: write` 推送，不設定可見度。第一個 `v*` tag 之前，由 org owner 把 BullionBear org 的 Package creation 預設設成 Public（一次）。一般 PR 不推這個 registry；CI 對 `registry:2` 跑同一支打包腳本，推了再依 digest 拉回。

session spec 宣告的 MD 實作以 digest 釘住，拉取的規則同策略（§13.1、DECISIONS E24-D009）。以下是內建的 conn worker 與 account worker。

MD、TD 不按 instance 釘版本（P9）。每次 spawn 取當時的最新：md-agent、td-agent 在背景每 60 秒（部署設定）把 `latest` 解析成 digest，拉取並解開，spawn 用最後一個通過 §8.3 檢查的版本，所以最多晚一個輪詢間隔（DECISIONS E12-D008）。MD、TD 仍各用一個 `-registry` 位址、帳密檔與布林 `-plain-http`，跟 STS 的 host 清單分開（E10-D126）；大小上限仍是部署設定。repository 預設是 `bullionbear/mftiko-md-conn`、`bullionbear/mftiko-td-account`（E12-D010）。拉不到或驗不過時，已就緒的版本照用；一個都沒有時 spawn 失敗重試，需求項目維持 `PENDING`，`reason` 是 artifact 的 reason（還在拉第一版時是 `artifact_pulling`），不寫 `REJECTED`（E12-D009）。worker 的版本看 `WorkerStatus.release`（Hello 回報的、build 戳進的版本）。開發與測試可以改用本機的 binary（`-conn`、`-account`），正式環境不用（E12-D010）。已經在跑的進程保持原來的 binary。部署新的 agent，或 agent 輪換，都不因此換 incarnation：行情連線不斷、tape 還在，account worker 不斷，session worker 也不斷（E01-D003、E01-D006）。

### 8.2 mftiko manifest

```json
{
  "schema": "mftiko.worker.v1",
  "kind": "strategy",
  "name": "chase",
  "runtime": "go",
  "os": "linux",
  "arch": "amd64",
  "entrypoint": ["bin/strategy"],
  "env": {},
  "sdk": { "lang": "go", "version": "1.0.0" },
  "contracts": ["worker.v1", "stsctl.v1", "md.v1", "td.v1"]
}
```

`md.conn` 的例子（release workflow 傳的 `-name` 與 repository 同名；`td.account` 同形，name 是 `mftiko-td-account`，contracts 見下表）：

```json
{
  "schema": "mftiko.worker.v1",
  "kind": "md.conn",
  "name": "mftiko-md-conn",
  "runtime": "go",
  "os": "linux",
  "arch": "amd64",
  "entrypoint": ["bin/worker"],
  "env": {},
  "sdk": { "lang": "", "version": "" },
  "contracts": ["worker.v1", "mdctl.v1", "md.v1"]
}
```

| 欄位 | 意思 |
|---|---|
| `schema` | manifest 自己的版本 |
| `kind` | `strategy`、`md.conn` 或 `td.account`。agent 只接受自己那一種 |
| `runtime` | `go`，或其他語言 SDK 自訂的名稱（例如 `python`、`rust`）。`mftiko-pack` 打包的策略與 `sdk.lang` 相同。只用於顯示與統計，平台不依它改變行為 |
| `os`、`arch` | 目標平台；與主機不符就 `INIT_FAILED` |
| `entrypoint` | 相對於 rootfs 的路徑，不得以 `/` 開頭、不得含 `..`；agent 換算成 `Launch` 的 `path`、`args`（§4.6）。Go 策略是 `["bin/strategy"]`。`md.conn` 與 `td.account` 是 `["bin/worker"]`（E09-D088）。Python SDK 例如 `["python/bin/python3", "-m", "<sdk>.run", "<module>:<Class>"]` |
| `env` | 放在平台注入的環境變數之前（§4.6）；不得設 `MFTIKO_` 開頭的變數 |
| `sdk` | SDK 的語言與版本。策略由 `mftiko-pack` 從 binary 填入：binary 嵌有 `mftiko.sdk=<lang> <version>` 加換行（`lang` 是小寫字母開頭的小寫字母與數字；`version` 以數字或 `v` 開頭，由字母、數字、`.`、`+`、`-` 組成），就照它填，例如 Rust SDK 的 `mftiko.sdk=rust 1.2.0` 填成 `{"lang":"rust","version":"1.2.0"}`；同一份可重複出現，內容不同就拒絕打包。沒有這一行才是 Go：`lang` 是 `go`，版本取 buildinfo 裡 `github.com/BullionBear/mftiko` 的版本（例如 `v1.2.0`），Go SDK 不嵌這一行。版本照各 SDK 原樣，不正規化（E09-D099）。自己寫 manifest 的 packer（例如 Python SDK 的）自行填寫。`md.conn` 與 `td.account` 留空，`lang` 與 `version` 都是空字串（E09-D089） |
| `contracts` | 支援的 C4、C5、C6 契約 major；STS 在 spawn 前比對。策略由 SDK 把這份清單以可辨識字串嵌入 binary（Go SDK 與 `Hello.contracts` 同源；其他語言的單一 binary 照同一格式），`mftiko-pack` 從 binary 讀出填入，不比對 sdk 版本；讀不到就拒絕打包（DECISIONS E09-D035，取代 E09-D012；E09-D099）。非策略 kind 不讀嵌入字串：`md.conn` 固定 `worker.v1`、`mdctl.v1`、`md.v1`，`td.account` 固定 `worker.v1`、`tdctl.v1`、`td.v1`，pack 依 kind 填入（E09-D089、E24-D017） |

**相容規則（E09-D093）。** manifest 是 JSON，不經 `buf breaking`，規則寫在這裡。同一個 `schema`（`mftiko.worker.v1`；資料 artifact 的 config 是 `mftiko.data.v1`，§8.4）之內只能新增欄位；新欄位的零值（缺席）必須保持舊的意思。讀的一方忽略不認得的欄位。改名、刪除、改型別或改意思就換 `schema` 字串，讀的一方不認得的 `schema` 一律以 `artifact_bad_manifest` 拒絕。

`mftiko-pack` 的 `-kind` 是 `strategy`、`md.conn` 或 `td.account`，預設 `strategy`；省略時與顯式 `strategy` 相同（E09-D088）。`md.conn` 與 `td.account` 可以改用 `-dir` 打包一整個目錄，`-entrypoint` 指名裡面的執行檔、`-runtime` 寫語言（E24-D017）。一期只打包 `linux/amd64`（E09-D090，E09-D034 不收 OCI index）。

### 8.3 主機上的處理

三種 agent 都照這個流程，程式共用（`internal/platform/artifact`，DECISIONS E00-D006）。MD、TD 的第 1–3 步在背景做，對象是 `latest` 解析出的 digest（§8.1，E12-D008）；內容不合格（永久錯誤，401、403、404 除外）的 digest 不再拉，暫時錯誤以 1–60 秒退避重試（E12-D009）。

1. 取得 image manifest 與 config。digest 指向 OCI index（多平台清單）時拒絕，不從 index 裡挑一個平台（DECISIONS E09-D034）。檢查 config 的 mediaType（`application/vnd.mftiko.worker.config.v1+json`）、`schema`、`kind`、`os`／`arch`、`contracts`、總大小。呼叫端傳入這次需要的契約，manifest 的 `contracts` 必須全部包含，多出來的不算錯，缺任何一個就是 `artifact_contracts_mismatch`（E09-D029）。下載前把 manifest 宣告的 config 與各層大小加總，超過上限（部署設定，預設 1 GiB，E09-D013）就是 `artifact_too_large`，不下載；下載中實際讀到的位元組不得超過該描述子宣告的大小（E09-D032）。不符就不 spawn；策略以 `INIT_FAILED` 結束 session。錯誤帶 reason，並標明永久或暫時：registry 連不上或回應 5xx 是暫時，401 與 403（`artifact_unauthorized`）以及 artifact 本身不符是永久。套件不重試；要不要重試、何時標 `INIT_FAILED`，由呼叫端決定（E09-D028）。STS 的呼叫端把 rootfs 與 inputs 的拉取與解開放在 reconcile 之外的背景 goroutine，共用最多同時 4 個（E09-D058、E09-D074）；計畫只放 rootfs 與所有 inputs 都就緒、volume 已建立的 session，期間 phase 維持 `PENDING`。永久錯誤以 `INIT_FAILED` 結束、不 spawn，reason 用 artifact 的 reason，不寫 `artifact_pull`；暫時錯誤用骨架 Backoff（1–60 秒）重試到指派消失、不放棄，並在 `SessionStatus` 寫 `artifact_pull`（失敗次數與第一次失敗時間），成功即清除（E09-D058、E09-D074、E12-D067、E12-D068）。正式路徑一律從 artifact 起，沒有 `-worker`（E09-D060，取代 E09-D043）。
2. 缺少的層先下載到 `${DATA}/layers/` 下的暫存檔，邊下載邊算 sha256，驗過才 rename 成 `<digest>`；驗不過就刪暫存檔，不留半檔。啟動時清掉殘留的暫存檔。同一個進程裡，同一層的並行請求只下載一次（E09-D030）。`<digest>` 這個檔名只在驗證通過之後才出現，重用時只比對大小，不重算 sha256（E09-D031）。
3. 依序直接解壓寫入 `${DATA}/artifacts/<image digest>/rootfs`。層快取存的是 tar.gz，內部檔案無法 hardlink；`artifacts/<image digest>/` 內記一份所用層的清單，供 GC 判斷層是否被引用（E09-D050）。同一個目錄以 `repository` 檔記下呼叫端用來拉的 repository 字串（E12-D011）。STS 記下的是含 host 的完整路徑（E10-D122）；MD、TD 仍記下不含 host 的路徑，位址由 `-registry` 接上（E10-D126）。只接受一般檔、目錄、指向 rootfs 內的相對 symlink、指向 rootfs 內前面已出現檔案的 hardlink。拒絕絕對路徑、`..`、指出 rootfs 的 symlink（含絕對 target）、裝置檔、FIFO、setuid／setgid、OCI whiteout（`.wh.`）。uid／gid 一律忽略，檔案屬 agent 使用者（E09-D051）。寫入用 `os.Root`，擋住經 symlink 逃出 rootfs（先 `a → /etc` 再 `a/passwd` 這種），不自己逐段檢查路徑（E09-D052）。解壓後總大小與 entry 數是部署設定。STS 用 `-max-unpacked-bytes` 與 `-max-unpacked-files`（環境變數 `MFTIKO_MAX_UNPACKED_BYTES`、`MFTIKO_MAX_UNPACKED_FILES`）；省略或 0 是 4 GiB、100,000，負值讓 agent 不啟動（E15-D012）。MD、TD 仍用這兩個預設。rootfs 與每個 input 用同一組上限、各自比、不加總（E15-D013、E15-D014）。超過與其他拒絕一樣處理，永久 reason 是 `artifact_unsafe_layer`，策略以 `INIT_FAILED` 結束。層的 sha256 正確，不刪快取，交給 GC（E09-D053、E09-D054）。同一 image digest 在同一進程只解一次；解到暫存目錄再 rename，rootfs 目錄存在即完整、直接重用不重驗；啟動時清殘留暫存目錄。任一拒絕都整個作廢，不留半個 rootfs（E09-D055）。解開函式收一組層與目標目錄，資料 artifact 解到 `sessions/<id>/inputs/<name>/` 時呼叫它，拒絕規則相同（E09-D057）。
4. 依 §4.6 的對應表換算成 `Launch` 交給 shim；shim 以 rootfs 為工作目錄執行 `entrypoint`。
5. GC：策略的 rootfs 沒有被非 terminal session 釘住、也不是目錄裡的最新版，就刪；MD、TD 的 rootfs 沒有進程在用、也不是最新版，就刪；層沒有任何 rootfs 引用，就刪。GC 在每一輪 reconcile 裡做，不另外排時間（DECISIONS E09-D015）。`GC(keep)` 收要保留的 image digest，刪其餘 rootfs，再刪沒有 rootfs 引用的層；函式不判斷目錄裡的最新版。目錄裡的最新版是 `latest` tag 指向的 digest（E10-D013、E09-D087、E12-D011–E12-D015）。正在拉取或解開的 digest 由呼叫端放進 `keep`。暫存檔與暫存目錄不碰（E09-D056）。三種 agent 每一輪 reconcile 都呼叫一次 GC，只做本機檔案操作，reconcile 不呼叫 registry；失敗只寫 warn log（E12-D015、E09-D059）。STS 的 keep 是非 terminal session 用到的 image digest，加上正在拉取或解開的 image digest（E09-D059），再加上磁碟上有紀錄的 repository 的 `latest`。只查這些 repository，不抄 API 的策略清單。解開 rootfs 時在 `artifacts/<digest>/repository` 記下呼叫端用來拉的 repository 字串；STS 是含 host 的完整路徑，MD、TD 仍是不含 host 的路徑（E12-D011、E10-D122、E10-D126）。此改動前解開、沒有紀錄的 rootfs 照舊只保留被釘住的。每個 repository 在背景解析 `latest`，啟動時與之後每 60 秒（`-artifact-poll`，同 E12-D008）；GC 只讀快取結果（E12-D012）。registry 不可用、`latest` 不存在、或尚未成功解析過，該 repository 在磁碟上的 rootfs 全部保留，直到下次解析成功（E12-D013）。另一組是正在拉或正在解的 input 層 digest；解開之後不再傳入，之後的 incarnation 沿用解開的目錄。策略 artifact 的層在 `Pull` 回傳後以 HoldLayers 保留，直到 `UnpackImage` 結束（成功或失敗）；下載期間的空窗不另處理（E09-D073）。MD、TD 的 keep 是正在跑的 worker 用的 digest（`/proc/<pid>/exe` 在 `${DATA}/artifacts/<digest>/rootfs` 底下）、正在拉或解開中的 digest，加上 `latest.Source` 最後一個通過驗證的 digest。最新一次拉取失敗、尚未解開完成的版本不在磁碟上，不需保留（E12-D014）。`Pull` 回傳後到解開結束前，層以 HoldLayers 保留，與 STS 相同（E09-D073）。

### 8.4 資料 artifact（E09-D004）

| OCI 物件 | 內容 |
|---|---|
| manifest | `artifactType` 是 `application/vnd.mftiko.data.v1`；一層 |
| config blob | `application/vnd.mftiko.data.config.v1+json`：`{"schema": "mftiko.data.v1", "source": {"session_id": …, "incarnation": …, "clean": …}}`。運維上傳的沒有 `source` |
| 層 | `application/vnd.mftiko.data.layer.v1.tar+gzip`：檔案樹，路徑相對於 input 的根 |

**運維上傳（E15-D001–E15-D005、E15-D008、E15-D009、E15-D015）。** `mftiko-pack data -dir DIR -repo HOST/PATH [-tag TAG] [-plain-http] [-max-bytes N] [-max-unpacked-bytes N] [-max-unpacked-files N] [-L]` 把一個本機目錄打包成上表的一層並推送。stdout 只印 manifest digest，摘要印 stderr；`-tag` 選填。config 是 `{"schema":"mftiko.data.v1"}`，沒有 `source`。打包規則與下面第 3 點的 volume 相同：路徑排序、mtime 歸零、uid／gid 為 0、只留執行位元、hardlink 當各自獨立的檔案，同一棵樹得到同一個 digest。不同的是：解開時會被拒的項目（絕對路徑或 target 含 `..` 的 symlink、socket、device、fifo、名稱以 `.wh.` 開頭的項目）讓打包失敗，錯誤列出每個路徑，不推任何 blob。`-L` 時 symlink 一律跟著走，把 target 當下的內容當成一般檔或目錄打包；target 不存在、形成迴圈，或是 socket、device、fifo，仍然失敗。推送前以 `-max-unpacked-bytes` 與 `-max-unpacked-files` 檢查解開後的總大小與 entry 數（目錄與 symlink 也算，同 §8.3 第 3 點）；省略時是 4 GiB、100,000，0 也是這兩個預設，負值讓打包失敗。這兩個旗標要與 STS 的同名旗標一致，否則大於 STS 上限的樹推不出去（E15-D015）。壓縮後的 config 加層不超過 `-max-bytes`（預設 1 GiB，同 §8.3 第 1 點）；超過就不推。registry 已有的 blob 不重傳。帳密讀 `~/.docker/config.json`，`-plain-http` 是布林（E09-D040、E10-D126）。`mftiko-pack` 隨 CLI 的 release tarball 發佈（E15-D009）。

**建立 session 時（E15-D006、E15-D007）。** API 以 `allow` 比對每個 input 的 `repository`（同策略，§0、E10-D119），不在就是 `validation_failed`、`is not allowed`，在 registry 檢查之前。STS 的 data repository（`--data-repository`）因此必須在 `allow` 內，`state_out` 才能當下一個 session 的 input。API 讀 manifest 與 config，檢查 `artifactType`、config 的 mediaType 與 `schema`，並以宣告的 config 加層大小對 `max_input_bytes` 比，超過是 `is too large`（path `/inputs/<i>/digest`）。API 不下載層，也不檢查解開後大小（E15-D016）。`max_input_bytes` 要與 STS 的 `-max-artifact-bytes` 一致。

STS 主機上：

1. **spawn 前：** 每個 `InputDecl` 的層下載到 `${DATA}/layers/<digest>`（與策略 artifact 共用快取），驗 sha256，以 §8.3 的解開函式解到 `${DATA}/sessions/<session_id>/inputs/<name>/`（E09-D057、E09-D072）。下載、驗證、層快取與 single-flight 跟策略 artifact 相同；解開上限與 rootfs 同一組（§8.3 第 3 點）：省略或 0 是 4 GiB、100,000 個檔案，每個 input 各自比、不加總（E09-D053、E15-D012–E15-D014）。每個 session 的每個 input 只解一次，先解到暫存目錄再 rename；目錄已在就沿用，agent 重啟時目錄不在就重解（E09-D074）。拒絕的項目與 §8.3 相同。拉不到或驗不過就以 `INIT_FAILED` 結束、不 spawn，reason 用 artifact 的 reason。檔案 0444、目錄 0555，在暫存目錄裡改好再 rename，正式位置一出現就是唯讀（E09-D075、E09-D096）。
2. **volume：** `${DATA}/sessions/<session_id>/volume`，權限 0700，第一個 incarnation spawn 前建立，worker crash 或 agent 重啟後沿用磁碟上的目錄（E09-D077）。STS agent 在背景每 10 秒量一次實際佔用（`st_blocks`，同 `du`，間隔可設定）。超過 `Limits.volume_mb`（0 取部署預設 1024）就用一般 Stop 停下，phase `FAILED`、reason `volume_over_limit`，不重啟（E09-D076）。
3. **session terminal 之後：** worker 進程確定結束才打包，避免打包時 volume 還在被寫（E09-D078）。從未 spawn 的 session（例如 `INIT_FAILED`）沒有 volume 或 volume 是空的，直接清理。沒有任何一般檔或 symlink 就算空（只有空目錄也算）；socket、device、fifo 不算內容。空的不推、不寫 `state_out`，直接清理（E09-D081）。解開時會拒絕的一般檔（例如 `.wh.*`）仍算非空，打包時跳過並寫 log。進入 terminal 且進程已結束時，在 volume 旁寫 `sessions/<session_id>/terminal.json`（`session_id`、`incarnation`、`clean`）。`clean` 是最後一個 incarnation 的 `on_stop_completed`；被 SIGKILL 或沒有 `Stopped` 一律 false。agent 重啟時掃 `sessions/`，有這個檔且 volume 還在就接著推（E09-D082、E09-D026）。非空就打包成一層：依路徑排序、mtime 歸零、uid／gid 為 0；只收解開時接受的項目（一般檔、目錄、指向 volume 內的相對 symlink，E09-D051）；權限只保留執行位元（檔案 0644／0755，目錄 0755）；其他項目（指向外面的 symlink、socket、device）跳過並寫 log，不讓推送失敗；hardlink 當各自獨立的檔案。打包可重現，重推得到同一個 digest（E09-D080）。層先打包成 `${DATA}` 下的暫存檔再串流上傳；manifest、config、層的 mediaType 照本節；憑證與 plain-HTTP host 清單用拉 artifact 的同一份設定（E09-D033、E10-D124、E09-D079）。推到設定的 data repository（完整的 `host/path`，E10-D125），tag 是 `<session_id>`（E09-D025）。成功後寫 `SessionStatus.state_out`：`size_bytes` 是層的壓縮後大小，`at_ns` 是推送成功的時間，`digest`、`repository`、`clean`、`incarnation` 照本節（E09-D083）。推不成功就保留 volume，以 1 秒起、上限 60 秒退避，一直重試到成功，不擋 terminal 的 `SessionStatus`（phase 先寫，`state_out` 成功後再補，E09-D026）。重試推同一個暫存層，不重新打包；registry 拒絕或請求本身有誤（永久的 artifact 錯誤、`ErrRequest`）改以 1 分鐘起、上限 1 小時退避；agent 停止時刪掉暫存層。沒有設定 data repository 時不打包、不推：volume 保留，每個 session 寫一次 log，之後每小時看一次；設好 repository 重啟 agent 後照上面接著推（E09-D100）。清理分兩段（E10-D016，修改 E09-D084、E09-D023）：推送成功（或空 volume）且 worker 已結束後，只刪 volume 與 inputs（先改回可寫，E09-D075）。第二段在第一段完成，而且 reconcile 手上的 spec 檢視裡沒有這個 session 時才做，不另外對每個 session 打 etcd Get；agent 啟動後要等第一次完整 list 同步完成才開始，避免快取還是空的時候誤刪（E10-D019）。刪除順序是 shim 的 log 檔（`${WORK_DIR}/log/sts/{h}.*`，含 `{h}.shim.log`）、以 `Incarnations.Forget` 刪 incarnation key、`terminal.json`，最後刪掉整個 `sessions/<session_id>/`（E10-D020）。`terminal.json` 留到最後，中途 crash 下一輪可以接著清，也用來和 E09-D044 那種從未 spawn 的目錄分開。第二段是 level-triggered：每輪 reconcile 判斷；agent 重啟後 list 一次，第一段已完成、spec 已不在的照樣清；只清本機有 `terminal.json`、確認過 terminal 的 session。spec 在 terminal 之前被刪（§3.3 N3 `ended_by_spec`）也一樣：session 照常結束、推完 `state_out`、第一段完成後才清。
4. **GC：** 層快取的規則同 §8.3。正在拉或正在解的 input 層另外保留，解開後不再保留（E09-D073）。registry 上的資料 artifact 一期不刪，STS 與 API 都不刪：新 session 可以在 W5 的保留期之後仍以 digest 引用舊的 `state_out`（E10-D017）。容量由運維管理。

## 9. session worker 的實作契約（給其他語言的 SDK）

平台只出 Go SDK，它是參考實作（DECISIONS E08-D002）。其他語言（例如另外實作的 Python SDK）只要做到本節的每一條，就能在平台上跑，平台不需要為它改任何東西。

- **必須**：契約。違反時平台會判定失敗、拒絕請求，或行為與其他策略不一致。
- **建議**：讓行為和 Go SDK 一致，或避開已知的坑。

### 9.1 打包與環境

1. **必須**以 §8 的 OCI 格式打包。manifest 填 `runtime`、`entrypoint`、`sdk`、`contracts`。單一 binary 用 `mftiko-pack` 打包時，嵌入 `mftiko.contracts=` 與 `mftiko.sdk=` 兩行（§8.2），不要偽造 Go buildinfo。`contracts` 列出實作的 major（`worker.v1`、`stsctl.v1`、`md.v1`、`td.v1`），STS 在 spawn 前比對。
2. **必須**把解譯器、SDK、第三方套件全部放進 artifact。不得假設主機上有任何語言 runtime 或套件。
3. **必須**從 §5.4 的環境變數取得身分與位址，不得覆蓋 `MFTIKO_*`。憑證不在環境變數裡，在 `Init` 的 payload 裡。
4. **必須**只寫 `MFTIKO_VOLUME_DIR`（與系統暫存目錄）；`MFTIKO_INPUT_DIR` 唯讀（DECISIONS E09-D004）。**必須**用原子寫入：同一目錄的暫存檔、寫完 fsync、rename 蓋上目標、再 fsync 目錄（E08-D052）。中途被殺時目標檔要不在、要不仍是上一份完整內容。讀取順序是函式，策略自己呼叫：volume 有該檔就用 volume，否則用 inputs，兩者都沒有就從零開始（E09-D004、E08-D051）。SDK 不在啟動時自動還原。
5. **必須**讓自己開的子進程跟著 worker 一起結束。shim 對 worker 的 process group 送信號（§4.3）。
6. STS 在 spawn 時不讀 conformance 報告（E08-D032）。「宣稱支援必須先通過」是發布流程，不是 agent 的檢查。
7. **建議**把診斷 log 寫到 stderr，一行一個 JSON 物件，帶 `time`、`level`、`message`、`component`（`strategy`）、`version`、`commit`（策略自己的 release，不是平台的 buildinfo），在 session 裡再帶 `session_id`。`level` 用 zerolog 的字串：`trace`、`debug`、`info`、`warn`、`error`、`fatal`、`panic`。部署端的 log 告警依 `level` 與 `message` 比對（DECISIONS E16-D005、E16-D012、E16-D020），不照做的 SDK 那些告警不會響。等級與格式讀 `MFTIKO_LOG_LEVEL`、`MFTIKO_LOG_FORMAT`（§5.4）。stdout 留給策略自己的資料。Go SDK 的 `Context.Log` 與套件層級的 `Log` 回傳 `zerolog.Logger`（E15-D017–E15-D022）。

### 9.2 C4：fd 3

1. **frame**：4 bytes big-endian 長度加一則 protobuf，上限 1 MiB。上行 `WorkerUp`，下行 `WorkerDown`（§5.1）。拿到 fd 3 先設 close-on-exec：worker 起的子進程不能拿著它，否則 worker 死了 shim 也讀不到 EOF，子進程還能冒充 worker 送訊息。
2. **流程照 §5.2：**
   - 啟動後先送 `Hello`。`contracts` 列出這支 worker 實作的 major。agent 從中挑 C5 的 `stsctl.v1`。conformance 讀同一份清單決定 skip（§9.8）：session worker 在這裡列出 `worker.v1`、`stsctl.v1`、`md.v1`、`td.v1`。
   - 收到 `Init`：解析 payload → 呼叫策略的 `OnInit` → 回 `Done(INIT, ok)`。`Init` 還沒成功時收到其他訊息，或第二則 `Init`，照 §5.2 以 `INIT_FAILED` 結束，不呼叫 hook（E08-D037）。
   - 收到 `Start`：套用 `Bindings`、訂閱 subject → `OnStart` → 回 `Done(START, ok)` → `Stage(running)`。`Init` 已成功而 `Start` 尚未成功時收到 `Stop`：`Exiting(DONE)`、`Stopped(false)`、exit 0，不呼叫 `OnStart` 與 `OnStop`（E08-D037）。
   - `deadline_ms` 內沒完成，算 `INIT_FAILED`（E08-D007）：不等 hook 返回，`Done(verb, false)`、`Exiting(INIT_FAILED)`、`Stopped(false)`、exit 10。0 表示不限時。Start 逾時不跑 `OnStop`；Start 失敗（非逾時）要跑（E08-D008）。
3. **`Beat` 每 1 秒一則**，必須由不會被 hook 阻塞的執行緒送。做不到時，由 §9.7 的保險接手。
4. **`Report`**：`stsctl.Report` 有變化時送，至少每 5 秒一次；最新一份取代舊的。`QueueStat` 的 `td`、`md` 兩個 buffer 都要回報（§9.5）。`bindings_applied` 是 MD path 已經套用的 binding `Version`（epoch 與 seq）；還沒套用過就不填。這份版本變了就送，不等 5 秒。`event_log` 只在策略事件紀錄開啟時填（§12，E20-D007）；phase 1 只有 Go SDK 寫事件紀錄，其他 SDK 不填。
5. **結束的順序必須是**：停止交付 MD、等目前的 hook 跑完 → 送 `Exiting(outcome, reason)` → `DONE`、`FAILED` 先交付 TD buffer 裡已經收到的事件（這段 `Submit`、`Cancel`、`BatchCancel`、`Recon` 都拒絕，`td.evt` 先不退），`CRASHED` 不交付 → 該跑的才跑 `OnStop`（§5.3）→ `DONE`、`FAILED` 的 `OnStop` 可以 `Cancel` 與 `BatchCancel`，`Submit` 與 `Recon` 仍拒絕；`OnStop` 返回後，在同一個期限內交付這些撤單的 `td.order` 回覆與後續讓單進入終態的 `td.evt`，然後才退訂 `td.evt`（E08-D067）→ 送 `Stopped(on_stop_completed)` → 以 §5.3 的 exit code 結束（DECISIONS E08-D003）。`Exiting` 不等交付，一停下就送。`CRASHED` 不開這條撤單。
6. **收到 `Stop`**：在 `grace_ms` 內走完上面的流程。`grace_ms` 從 shim 收到 `Stop` 起算，涵蓋整個收尾，不只 `OnStop`（§4.3）。逾時 shim 會 SIGTERM，再逾時 SIGKILL。SIGTERM 當成 `Stop` 處理。Go 的參考實作由 worker main 以 `signal.NotifyContext` 接 SIGTERM，把取消的 ctx 傳入 C4；C4 自己不攔訊號（E08-D006）。因 `Stop` 或 SIGTERM 而結束時，`OnStop` 的 ctx 期限是 `grace_ms` 的剩餘；只有呼叫端 ctx 取消、沒有帶 `grace_ms` 的 `Stop` 時不另造期限（E08-D009）。worker 自行結束（`Run` 返回）時，期限改為 plane 在 `Init` 成功後交給 C4 的 `hook_timeout_s`。Go 的 C4 不解析 C5 payload，plane 以 `HookTimeout` 交出一個 `time.Duration`；沒交（回 0，或不是這個介面，MD 與 TD 即是）就不限時。這段逾時不等 `OnStop`，exit 21，不送 `Stopped`，`Exiting` 的 outcome 不變（E08-D003）。Start 失敗不套這個期限。
7. **fd 3 讀到 EOF（shim 消失）**：必須自行 graceful stop（§4.5 S2）。
8. **`Controller`**：記下目前有沒有 agent。沒有時，對 agent 的 `Relay` 會收到 `Undeliverable`。
9. **live config 與 `Applied`**（§5.2，E01-D011）：`Init` 成功時，若 `live_digest` 不是空的，在 `Done(INIT, ok)` 之前送 `Applied{live_digest}`。STS 的 `Live.payload` 是 `stsctl.Bindings`（完整快照，不是 `Command`）。套用規則與 `Start`、`Command.bindings` 相同（E08-D046）。成功，包含版本沒有比較新、集合不變，就送 `Applied{digest}`，原樣帶回 agent 給的 digest。selector 或快照不合法就不送，agent 會再送。

### 9.3 C5：`stsctl.v1`

1. `InitPayload`：`session_id`、`incarnation`、策略參數（`params`，平台不解讀）、`feeds`、`accounts`（含 `algo_ids`）、`nats`（§9.4），以及 prehook 用的 `recv_window_ms` 與 watchdog 用的 `hook_timeout_s`（§9.5）。這兩個是 STS agent 把 spec 的「0 = 預設」解析之後的實值，不會是 0；SDK 不必知道預設值，收到 0 以 `INIT_FAILED` 結束（DECISIONS E08-D003）。`event_log` 是 spec 的事件紀錄開關，原樣抄來（§12）。Go SDK 依它寫事件紀錄；phase 1 其他 SDK 可以忽略它，忽略時不送 `Report.event_log`（E20-D009）。
2. `StartPayload.bindings` 與 `Command.bindings`：完整快照，帶 `Version`，**只套用比手上嚴格更大的**（先比 epoch，再比 seq；手上還沒有時第一份就套用，包含 version 0）（§6、E08-D046）。集合是列出的 feed subject：多出來的訂閱，少掉的退訂。快照裡有 selector 就回 error，不解析成員（E08-D022、E08-D046）。
3. `Command.fail`：以 `FAILED` 結束（跑 `OnStop`，exit 30）。
4. protobuf 的讀取端**必須**容忍未知欄位與未知 enum 值（§1）。
5. `Live.payload` 是 `stsctl.Bindings`，與 `StartPayload.bindings`、`Command.bindings` 同一份快照格式（E01-D011）。`Relay` 的 payload 才是 `Command`：`bindings` 套用，失敗只記 log、不結束 session；`fail` 以 `FAILED` 結束。

### 9.4 C6：NATS

1. **連線**：用 `InitPayload.nats` 的 `user_jwt` 與 `seed`；reply inbox 前綴設成 `inbox_prefix`。位址是 `MFTIKO_NATS_URL`。不得使用其他憑證（DECISIONS E09-D006）。`Init` 期間連不上時，在 `deadline_ms` 內以退避重試，到期以 `INIT_FAILED` 結束（E08-D050）。`deadline_ms` 為 0 則重試到連上或收到 `Stop`（E08-D007）。
2. **feed 的 subject 用 binding 給的，不自己組**（DECISIONS E01-D006）：
   - feed：`FeedBinding.subject`。
   - selector：一期不實作。快照裡有 selector 就回 error，不把 `subject_prefix` 組成員 subject（E08-D022、E08-D046）。
   - `md.view`：把 feed subject 開頭的 `md.v1.f.` 換成 `md.v1.view.`（E04-D055）。
   - `md.fetch`：`md.v1.fetch.{venue}`（E04-D056）。請求以 UID 指定商品（E08-D065）；venue 是這個商品在活躍表上的 venue，人讀的名字，與 `sym.v1.changed.{venue}.{category}` 的 venue 相同。這不是 feed，不從 binding 來，SDK 也不選 region。行情 subject 不帶 venue。
   - `md.view` 與 `md.fetch` 一次請求等 `InitPayload.recv_window_ms`。逾時或沒有 responder，callback 收到 error。回覆走 TD buffer（E08-D048）。
3. **`md.f` 的訊息**：先讀 envelope（§7.1）。v1 的 payload 從 offset 40 開始。長度小於 40、`version` 不是 1、或保留 byte 不是 0，丟掉這則，計入 `QueueStat.dropped`，寫 log，session 不結束（E08-D049）。不依長度 byte 跳過較長的 envelope。商品以 payload 的 `FeedEvent.uid` 辨識，不從 subject 推（E08-D065）；tape、book 快照、`md.fetch` 的回覆也各自帶 `uid`。envelope 壞掉的仍先計入 `dropped`。envelope 可讀、但這個 topic 沒有 hook 的，在解碼 payload 之前跳過（E08-D005）。
4. **tape 接 live（E04-D037、E08-D047）**：SDK 不自動向 `md.view` 要 tape，也不扣住 live。live 立即交付，仍走 prehook。策略要歷史時自己呼叫 `Tape`，把 `(conn_epoch, seq)` 小於等於 `TapePage.head` 的當成重複、大於 `head` 的當成新的。ring 裡沒有事件時，`head` 是目前的 `conn_epoch`、seq 0。book 由 SDK 維護：快照只向 MD 的 `md.view` 要 `BookSnapshot`（MD 自己的本地本），不向交易所要（E08-D057）。未同步（含 `not_synced`）退避重試、不呼叫 `OnBook`，`Book` 回 `(nil, false)`（E08-D060）。`reset` 清掉本地本並重要快照（E08-D061）。
5. **下單**：`Submit`、`Cancel` 必須帶 `session_id`。`client_order_id` 的 algo 欄位只能用 `AccountDecl.algo_ids` 裡宣告給該帳號的（DECISIONS E06-D002）：TD 不解碼、不檢查，這一條只由 SDK 遵守（E06-D033）。`Cancel` 與 `BatchCancel` 只收 `client_order_id`。`BatchCancel` 不檢查歸屬：TD 以 client id 對到活單後一對一轉發。一次撤掉某 algo 全部掛單由 SDK 照 `ViewReply.cancel_batch` 自己拆批，沒有批次撤單就改走單筆 `Cancel`（E06-D025、E06-D031）。商品以 UID 指定（E02-D003）。下單、撤單、`td.view`、`td.evt` 的 subject 是 `td.{order,view,evt}.{td_instance}.{api_id}`。`td_instance` 來自 `AccountDecl.td_instance`（STS 交給策略的帳號資料），SDK 用它與 `api_id` 拼，不自行推測，也不退回 `td.{order,view,evt}.{api_id}`。`td_instance` 不得含 `.`、`*`、`>` 或空白。其他語言的 SDK 同一條規則（E21-D042–E21-D044）。
6. **`client_order_id`**：照 §2 的版面 `ver(4) | algo(10) | ts_ms(40) | seq(10)`，`ver` 填 1，以十進位字串傳。seq 計數器一個進程一個，所有 algo、所有帳號共用（E08-D011）。同一個進程內 `ts_ms` 單調；時鐘倒退沿用上次的 `ts_ms`。同一毫秒的 `seq`（0..1023）用完時，`ts_ms` 往前借一毫秒，不設上限，所以 `ts_ms` 可能超前牆鐘；實務上不會發生，要每秒超過一百萬筆（E08-D012）。時間由呼叫端傳入。產生器狀態不持久化。跨 incarnation 撞號是接受的理論風險：撞到時 TD 依冪等處理，內容不同回 106，內容相同回原結果（E08-D013、E06-D019）。Go SDK 的產生器是 `sdk/internal/cloidgen`：`ts_ms` 與 seq 併成一個 uint64，以 `atomic.CompareAndSwap` 更新，不用 mutex（E08-D014）。algo 必須在該帳號的 `AccountDecl.algo_ids` 裡，否則 SDK 同步回 error，且不取號（E06-D033、E08-D014）。
7. **`td.order` 的回覆只有 ack 或本地拒絕（E06-D010）**：`accepted` 為真只表示 TD 收下了，之後的狀態從 `td.evt` 的 `OrderUpdate` 拿；`accepted` 為假是 1xx，原樣交給策略。**沒有 responder**：當成 101（`ACCOUNT_OFFLINE`）的本地拒絕交給策略（§7、DECISIONS E08-D001）。一次 `Submit`、`Cancel`、`BatchCancel` 的等待是 `InitPayload.recv_window_ms`（E08-D043）。**`Submit` 逾時**：以 `ORDER_STATUS_UNKNOWN` 交給策略，不查 `td.view`、不重送（E08-D043、E06-D005）。**撤單逾時**：不標 `UNKNOWN`、狀態不變，SDK 不另外通知策略，等 `td.evt`（E08-D045）。
8. **商品資料（E08-D004、E08-D023–E08-D026）**：策略交易哪些商品是策略自己的設定（`params`），平台不從 spec 推。策略在 `OnInit` 或 `OnStart` 以 ticker 向 SDK 解析（`sym` 的 `GetRequest`，可以阻塞），拿到 UID 與欄位；SYM 查不到就是平台不支援，以 `INIT_FAILED` 結束。其他 hook 呼叫 `Resolve` 同步回 error。之後的 hook 不得阻塞。`Info(uid)` 只讀 SDK 的記憶體，回 `(symbol.Info, error)`；這個 session 沒有 `Resolve` 過的 UID 回 error，框架不重試、也不替策略結束（E08-D024、E08-D025）。SDK 只追蹤 `Resolve` 過的商品：訂閱它們所屬的 `sym.v1.changed.{venue}.{category}`，收到通知、約每 5 分鐘比對 revision 發現落後、或 NATS 重連時，以 `GetByUidRequest` 重拿那些列（§7.3）。事件一律照常立即交付。沒見過的 UID（策略沒有 `Resolve` 過的，例如 `Recon` 裡的舊持倉）不在背景查 SYM，也不扣住事件（E08-D023）。一期沒有 selector（E08-D022）。已解析的商品下架、`changed` 之後搬到終結表時，以 `GetByUidRequest` 加 `include_inactive` 重拿，保留最後一份並標為不活躍，`Info` 仍查得到（E08-D026）。不要每次下單都問 SYM。

### 9.5 交付語意（DECISIONS E08-D003、E08-D015–E08-D017、E08-D057–E08-D061）

1. **單一 dispatcher**：hook 一次一個、依序執行。策略程式碼不需要鎖。跨執行緒只有 `Post` 一個入口。
2. **兩個 buffer：**
   - TD：`td.evt`、下單與撤單的回覆、timer、`Post`、`md.view` 與 `md.fetch` 的回覆。FIFO，不丟。上限是 SDK 內的常數 65536 筆，不進契約，spec 不能設定；滿了以 `FAILED` 結束（E08-D015）。同一個 timer 積了多次只觸發一次。
   - MD：所有行情。一塊預先配好的 32 MiB `[]byte` ring，每則可變長。放不下就丟最舊的若干則直到放得下，跳過正在讀的那一則；單則大於整個 ring 直接丟，計入 `dropped`（E08-D016）。
3. **每跑完一個 hook**：TD 有東西就先取 TD；TD 空了才取 MD。
4. **prehook**：MD 事件交給 hook 之前只看 envelope：`now − md_ts_ns > recv_window_ms` 就丟，不解碼 payload。通過的才解析。`now` 在 dispatcher 從 ring 取出這則時取，不是收訊時，所以 window 包含本地排隊。
   - **`orderbook_delta` 不進 prehook（DECISIONS E08-D003）：** 一律解碼、套進本地 book，book 才不會因為過載跳號。只有「呼叫 `OnBook`」受同一個規則管：太舊就不呼叫，下一則新鮮的套用之後才呼叫。這種 delta 不計入 `QueueStat.dropped`。
5. **hook 的時間預算：**
   - 軟上限：hook 執行超過 100ms 計一次 `hook_slow`，並記 log。`hook_blocked_ms` 是目前這個 hook 已執行的時間，沒有 hook 在跑就是 0。100ms 是 SDK 常數，不是 spec 欄位（E08-D017）。
   - 超過 `Limits.hook_timeout_s`：送 `Exiting(HUNG)`，不跑 `OnStop`，exit 21。
   - 沒有 `Stop` 的結束（策略 `Exit()`、`Fail()`、`Command.fail`、hook 拋出例外、fd 3 讀到 EOF）：`OnStop` 也算一個 hook，套 `hook_timeout_s`。超過就 exit 21，不送 `Stopped`；`Exiting` 已經送了，不再改（DECISIONS E08-D003）。結束途中交付 TD 的 hook 同樣受這個上限管。
   - hook 拋出例外：送 `Exiting(CRASHED)`，跑 `OnStop`，exit 20。
6. `QueueStat` 的 `depth`、`dropped`、`max_age_ms` 照實回報。`dropped` 含 recv window 丟掉的、ring 放不下丟掉的，以及壞 envelope（E08-D049）。
7. **本地訂單簿（E08-D057–E08-D061）：** `orderbook_delta` 由 SDK 套進本地 book，快照只向 MD 的 `md.view` 要，不向交易所要。斷號或 `conn_epoch` 改變就把這本標成未同步並重要。`not_synced` 與其他讀取失敗以 1 秒起、加倍到 30 秒退避。等快照時增量留在內部緩衝，上限 10000 筆或 10 秒，到了就丟掉並重要；緩衝裡的 delta 不是 hook。快照之後只套比快照新、而且連續的 delta。`reset` 清掉本地本、標未同步、重要快照，不套這則的檔位。檔數用 `book.DefaultN`，與 MD conn worker 相同（E04-D030），不用快照的窗口大小；tick 仍取自已 `Resolve` 的 SYM `Info` `price_tick`；沒有、或小於等於 0，或 UID 還沒解析，維持未同步並記日誌，不查 SYM。未同步時 `Book` 回 `(nil, false)`。`OnBook` 只在已同步、這一則已經套上、而且 `md_ts_ns` 仍在 `recv_window_ms` 內時呼叫。Go 實作在 `sdk/internal/bookpath`。

### 9.6 帳號狀態（DECISIONS E06-D003、E08-D053–E08-D056）

1. `OnStart` 之後，以 `td.view` 的 `ReconRequest` 取得第一份 `Recon`（E06-D033），處理方式同第 2 條。`td.evt` 在送出請求之前就訂好；回覆到之前收到的事件先扣住，回覆交給 `OnRecon` 之後，只放行 incarnation 相同、`seq` 大於 `ViewReply.seq` 的事件。扣住沿用 TD buffer 上限 65536，滿了以 `FAILED` 結束（E08-D041、E08-D015）。一次 `ReconRequest` 的等待是 `InitPayload.recv_window_ms`；逾時或沒有 responder 以 1 秒起、加倍到 30 秒重問，事件繼續扣住（E08-D042）。接上之後，新的 incarnation 或同一 incarnation 的 `seq` 斷號，扣住後續事件並重走這段流程，回覆交給 `OnRecon`（E08-D044）。第一份回覆放行時，incarnation 比 `ViewReply.incarnation` 舊的扣住事件可以丟掉；比它新的留在佇列裡，再送一次 `ReconRequest`，與接上之後相同，重複的詢問沿用 E08-D042 的退避（E08-D044）。
2. `Recon`（`td.evt` 推的與 `td.view` 問到的）：`open_orders` 以 `client_order_id` 的 algo 欄位篩成自己的 `algo_ids`，解不開的不屬於任何 algo；`positions`、`balances` 原樣交給 `OnRecon`。交給策略的 `Recon`、`OrderUpdate`、`Fill` 都要帶上帳號的 `api_id`：訊息本身沒有，帳號由 subject `td.evt.{td_instance}.{api_id}` 決定（E21-D042）。
3. 不提供可用性 hook（DECISIONS E08-D001）。策略只會拿到拒單與新的帳號狀態。
4. SDK 維護 OMS（自己 algo 的活單）與 Ledger（帳號的持倉、餘額），先更新再呼叫 hook（E08-D005、E08-D053–E08-D056）。`OnOrder`、`OnFill`、`OnPosition`、`OnBalance`、`OnRecon` 裡，`Order`、`OpenOrders`、`Position`、`Balance` 已經含這則事件。`OnFill` 不改這四個讀取的內容。下單被拒、逾時也當成單的狀態變化交給 `OnOrder`。`BatchCancel` 從這份 OMS 挑單（§9.4 第 5 條）。Go 實作在 `sdk/internal/tdpath`。
   - **OMS。** 鍵是 `(api_id, client_order_id)`，只放這個 session 在該帳號宣告的 algo。`Submit` 在送出前寫入 `PENDING_NEW`。`OrderUpdate` 帶完整狀態，整筆覆蓋，SDK 不推算下一狀態，也不從 `Fill` 改單。終態（`FILLED`、`CANCELLED`、`REJECTED`、`EXPIRED`）在 `OnOrder` 返回後從 OMS 移除：hook 裡面 `Order` 看得到這筆終態，`OpenOrders` 不含終態。
   - **Recon 換 OMS（E08-D054）。** 整份換成快照裡自己 algo 的活單。快照有的鍵用快照那一筆（終態不放進 OMS）；快照沒有的刪掉。例外只對這份回覆所回答的那次 `ReconRequest`：本地仍是 `PENDING_NEW`、是在該次請求送出之後才 `Submit`、而且快照沒有這筆，則保留。`td.evt` 推來的 `Recon` 不是 `ReconRequest` 的回覆，不適用這個例外。
   - **Ledger。** 每個 `api_id` 一份。持倉以 UID 為鍵，餘額以 asset 為鍵。`PositionUpdate`、`BalanceUpdate` 是絕對值，覆蓋出現的鍵，其他鍵留著；數值是 0 也照覆蓋留下，直到一份不含它的 `Recon`。同一則裡同一個鍵出現多次，後者覆蓋前者。`Recon` 整份換掉持倉與餘額，沒有列出來的鍵就沒有了。`Fill` 不改 Ledger，SDK 不從成交推算持倉或餘額（E08-D055）。
   - **餘額三格（E08-D053）。** `free`、`locked`、`prelock` 的意思見 §7.2。SDK 原樣保存，不把 `prelock` 轉進 `locked`，也不用三格相加。
   - **讀取（E08-D056）。** `Order`、`OpenOrders`、`Position`、`Balance` 每次回傳 protobuf 複製，讀取不阻塞。

### 9.7 平台的保險：不依賴 SDK

- STS agent 以 `Beat` 判斷 worker 是否卡住（DECISIONS E09-D020、E09-D066–E09-D068）：
  - 收到 `Done(START, ok)` 之前（`Init` 進行中，或 `Start` 已送、還沒完成）：超過該階段的 `deadline_ms` 再加 10 秒沒有 `Beat`。
  - 之後，含 `Init` 完成、等 `start` 的 `WAITING`：超過 `hook_timeout_s` 再加 10 秒沒有 `Beat`。兩個值都是 agent 解析後的實值（E08-D003、E09-D018）。
  - 符合任一條件，STS 經 shim 直接送 SIGKILL，不先送 `Stop`（E09-D066）。shim 的 `ExitInfo` 照實記這次結束（signal 9，沒有 `Exiting`）。STS agent 記住這個 incarnation，判斷重啟與寫 `SessionStatus` 時把 outcome 當成 `HUNG`、reason 當成 `no_beat`（E09-D067）。之後照 `RestartPolicy` 決定要不要重啟（E09-D019）。
- 這條保險讓「heartbeat 可能被 hook 卡住」的語言也能安全上線，但 hook 卡住期間的狀態不會被即時發現，延遲最多到上面的門檻。

### 9.8 conformance 測試

平台提供 `mftiko-conformance`（E08-D028）：黑箱。假 shim 走 fd 3，行程內嵌的 nats-server（E08-D030，`max_control_line` 262144，E08-D027），加上假的 MD、TD、SYM 對端（發 `md.f`、`td.evt`，回應 `td.order`、`td.view`、`md.view`、`md.fetch`、`sym`）。不另開一條給觀察用的 NATS subject。`Stage(running)` 表示訂閱已經完成。

這一期只收 worker 的執行命令（E08-D036）：`mftiko-conformance [-json 路徑] -- <worker argv>`。`-json` 另把同一份 JSON 寫到檔案。OCI artifact 解開留介面，這一期呼叫它是錯誤，不實作。

標準測試策略的行為由工具寫進 `InitPayload.params` 的 JSON 控制（E08-D035）。每種語言各自實作同一份設定。這個 repo 的 Go 版在 `examples/strategies/conform`，經 `sdk.Run` 掛上。buffer、prehook、recon 水位、`deadline_ms` 中止是 SDK 的事，不在策略裡重做。每個 PR 的 CI 都跑這支 Go 策略，整套必須全綠（E08-D064）。fakeworker 的違規檢查仍在 `go test`：合規跑一次，再以 `-violate <id>` 一次打開一種違規，該項必須 fail（E08-D033、E08-D034、E08-D039）。

工具對每一項給 `pass`、`fail` 或 `skip`。stdout 是下面的 JSON，stderr 是同內容的表格（E08-D031）。任一項 `fail`，行程 exit 1。沒有 `fail`（只有 `pass` 與 `skip`）exit 0。工具自己無法跑（沒有命令、artifact 還沒實作、NATS 起不來、不認識的檢查 id）exit 2，不出報告。STS 部署時不讀這份報告（E08-D032）。

`Hello.contracts` 是這支 worker 實作的 major。某項檢查相依的契約有一個不在裡面，該項 `skip`，不算 `fail`（E08-D038）。`detail` 寫缺的名字，例如 `md.v1 not in contracts`。

這一期的夾具：session `c0ffee`，`api_id` 7，`td_instance` `td-a`，`algo_id` 1，商品 UID 1001，feed `trade.Binance_Spot_BTCUSDT`，fetch 的 venue 是 `Binance`。MD instance 用 natsdev 產生的那一個，worker 用 `Start` 的 binding subject，不自己猜 instance。`recv_window_ms` 填 500，`hook_timeout_s` 填 1。

#### 設定（`InitPayload.params`）

JSON 物件，工具產生。欄位：

| 欄位 | 意義 |
|---|---|
| `hook_sleep_ms` | hook 進入後睡這麼久，用來證明 `Beat` 不被 hook 堵住 |
| `order_count` | 要送出的下單筆數 |
| `init_sleep_ms` | `OnInit` 睡這麼久，配合 `Init.deadline_ms` |
| `start_sleep_ms` | `OnStart` 睡這麼久，配合 `Start.deadline_ms` |
| `on_stop_sleep_ms` | `OnStop` 睡這麼久，配合 `hook_timeout_s` |
| `self_exit` | true：`Start` 成功後自己結束，不等 `Stop` |
| `probe_reads` | true：額外打 `md.view` 與 `md.fetch` |
| `scenario` | 空字串，或 `priority`、`prehook`、`ring`、`overflow`、`cloid`、`subject`、`recon`、`ctx`、`beat`、`shutdown` |
| `until_seq` | 看到這個行情 seq 才開始交付 |
| `api_id` | 帳號 |
| `algo_id` | 該帳號宣告過的 algo |
| `uid` | 商品 UID |

#### 檢查

| id | 相依契約 | 通過 |
|---|---|---|
| `flow` | `worker.v1` | 下面四段都過 |
| `beat` | `worker.v1` | hook 那一行印出之後的 2 秒內，`Beat` 的次數還在增加。合約仍是每 1 秒一則（§9.2 第 3 條）；多等一個週期，是因為起點可能剛好在一則 Beat 之後，下一則加上計時與排程的誤差會超過 1 秒 |
| `deadline` | `worker.v1` | `deadline_ms` 到了就 `Done(verb, false)`、`Exiting(INIT_FAILED)`、reason 是 `deadline`、`Stopped(false)`、exit 10；不等 hook，不跑 `OnStop`。`Init` 與 `Start` 各測一次 |
| `shutdown` | `worker.v1` | `Stop`：`Exiting(DONE)` 在 `Stopped(true)` 之前，exit 0。自己結束且 `OnStop` 超過 `hook_timeout_s`：`Exiting` 的 outcome 仍是 `DONE`，不送 `Stopped`，exit 21 |
| `buffer_priority` | `md.v1`、`td.v1` | 一則 TD 與一則 MD 都在佇列時，先 `OnOrder` 再 `OnTrade` |
| `prehook` | `md.v1` | `now − md_ts_ns > recv_window_ms` 的不交付，`now` 在取出時取；ring 是 32 MiB，放不下就丟最舊的直到放得下，單則大於 ring 直接丟。兩段都要 `QueueStat` 名稱 `md` 的 `dropped` ≥ 1。第二段是 70 則 512 KiB 再加 seq 10000 的小訊息：交付含 10000、不含 seq 1 |
| `td_overflow` | `td.v1` | TD 佇列上限 65536。第 65537 則以 `FAILED` 結束，reason 是 `td buffer full`，跑 `OnStop`，exit 30 |
| `cloid` | `td.v1` | 送出的 `client_order_id` 解得開、`ver` 是 1、algo 在該帳號的宣告裡、`(ts_ms, seq)` 嚴格遞增 |
| `subject` | `stsctl.v1`、`md.v1`、`td.v1` | 同一份 session JWT 擋下未授權的 publish／subscribe，包含同一個 `api_id` 的另一個 `td_instance`；下單只出現在自己的 `td.order.{td_instance}.{api_id}`，另一個 instance 的 worker 收不到；`td.evt` 不交錯 |
| `recon` | `td.v1` | 訂好 `td.evt` 再問 `td.view`。只交付 `source.incarnation` 等於 `ViewReply.incarnation`、且 `seq` 大於 `ViewReply.seq` 的事件。夾具的快照是 incarnation 3、seq 5。第一份回覆前可送出同一 incarnation、seq 4 與 seq 6；水位套上之後不送別的 incarnation（E08-D044：live 上的不同 incarnation 會重問，而下一份回覆仍是 seq 5，cursor 會退回） |
| `ctx` | `md.v1`、`td.v1` | `OnOrder` 與 `OnPosition` 各一則，呼叫當下本地狀態已經含這則事件（`ctx` true） |

`flow` 每段一個新行程：

1. `Start` 在 `Init` 之前：`INIT_FAILED`，不得 `Done(ok)`。
2. 第二則 `Init`：第一則 `Done(ok)`，第二則 `Done(false)`，exit 10。
3. `Init` 成功後、`Start` 之前的 `Stop`：`DONE`，有 `OnInit`，沒有 `OnStart` 與 `OnStop`，`on_stop_completed` false。
4. 正常：`live_digest` 的 `Applied` 在 `Done(INIT, ok)` 之前；`Done(START)`；`Stage(running)`；`Relay` 原樣帶回 corr；`Live` 回對應的 `Applied`；`Stop` 後先 `Exiting` 再 `Stopped`，exit 0；`OnInit`、`OnStart`、`OnStop` 都有。

#### 報告 JSON

```json
{"checks":[{"id":"flow","status":"pass","detail":"..."}]}
```

`id` 是上表的名字。`status` 是 `pass`、`fail` 或 `skip`。`detail` 是人讀的原因，空的可以不出現。

#### 策略觀察

stdout 一行一個 JSON 物件，行程結束後再讀，不拿它和 fd 3 的時間戳對先後。`false` 與 `0` 也要能看出有這個欄位。欄位：`hook`（`OnInit`、`OnStart`、`OnStop`、`OnTrade`、`OnOrder`、`OnPosition`、`OnRecon`、`gate`）、`ctx`（bool）、`seq`、`md`（bool）、`incarnation`、`view`、`fetch`、`queued`。`gate` 表示訂閱已完成、還沒交付。

#### 違規

fakeworker 的 `-mftiko-conformance` 跑上面這份行為；`-violate <id>` 只打開一種，id 與上表相同；`-contracts` 是逗號分隔的 `Hello.contracts`，預設 `worker.v1,stsctl.v1,md.v1,td.v1`。不認識的 `-violate` 使 worker exit 2。

| `-violate` | 做錯的事 |
|---|---|
| `flow` | `Init` 之前回 `Done(ok)`；第二則 `Init` 也回 `Done(ok)`；`Start` 之前的 `Stop` 去跑 `OnStop`；`Stopped` 寫在 `Exiting` 前面 |
| `beat` | 不送 `Beat` |
| `deadline` | `deadline_ms` 大於 0 時立刻 `Done(ok)`，不睡 |
| `shutdown` | `Stopped` 寫在 `Exiting` 前面 |
| `buffer_priority` | 先交付 MD 再交付 TD |
| `prehook` | 不套 recv window，ring 也不丟 |
| `td_overflow` | 收下第 65537 則，stdout 寫 `queued` 65537，不以 `FAILED` 結束 |
| `cloid` | `client_order_id` 用解不開的字串 |
| `subject` | 下單送到 `td.view.{td_instance}.{api_id}`，而不是 `td.order.{td_instance}.{api_id}` |
| `recon` | 水位以下、incarnation 不同的事件也交付 |
| `ctx` | `ctx` 填 false |

### 9.9 給 Python 實作的建議

- `Beat`、NATS 收訊放在獨立的 thread，hook 在主 thread。hook 卡在不放 GIL 的 C 擴充裡時，`Beat` 會停，§9.7 會接手。
- 不要讓 NATS 收訊和 dispatcher 共用同一個 asyncio loop：hook 一卡，收訊也跟著停（mftik 的經驗）。收訊放在獨立 thread，經由 thread-safe 的佇列交給主 thread。
- `multiprocessing` 用 `spawn` 或 `forkserver`：有背景 thread 時 fork 不安全。
- 沒有 `GOMEMLIMIT` 這種機制。`Limits.memory_mb` 由 SDK 自己遵守（例如監控 RSS），或交給主機的資源限制。
- Python SDK 的 TD subject 與 §7、§9.4 第 5 條相同：`td.{order,view,evt}.{td_instance}.{api_id}`，`td_instance` 來自帳號資料，不自行推測。實作在 lynxlinkage/mftik 另開票，這一版不開工（E21-D046）。

## 10. 待定

P1–P5 已依 DECISIONS 定案：P1 見 E08-D003 與 §1，P2 見 E04-D002，P3 見 E09-D003，P4 見 E09-D006，P5 見 E08-D003。v0.24 新增 P6–P10，v0.25 新增 P11，v0.28 新增 P12，v0.34 新增 P13–P15，v0.36 改寫 P13，v0.41 定案 P13 的寬度與範圍，v0.49 定案 P7，v0.54 定案 P6、P9，v0.56 新增 P16，v0.60 新增 P17。v0.73 定案 P14，從這一節移出，寫在 §7 與 E04-D055–E04-D057。v0.87 定案 P15（E08-D004）。v0.95 新增 P18。v1.29 定案 P8（E10-D006），v1.53 從這一節移出，寫在 §3.2 W10 與 E10-D006、E10-D007、E10-D008、E10-D042。v1.70 定案 P11，從這一節移出，寫在 §3.7 與 E12-D033–E12-D037。v1.95 定案 P18（E21-D001：落庫不在 mftiko，由 PMS 維護），從這一節移出：

- **P6 `DEAD` 的確切時機（E4、E6，2026-10-11）。** 已定，寫在 §3.5。`BACKOFF` 寫成 `PENDING`，`LOST` 維持最後狀態，仍被需要且不再重拉的 `EXITED` 才寫 `DEAD`。
- **P7 SYM 的變更通知（E2，2026-10-09）。** 已定，寫在 §7.3。subject 是 `sym.v1.changed.{venue}.{category}`（E04-D057），內容是 `Changed{venue, category, revision}`。用人讀的名字，不用 UID，不帶 `inst`。漏收以約每 5 分鐘的 `RevisionsRequest`，以及 NATS 重連時的比對發現；落後就重載那張活躍表。
- **P9 MD、TD 的 artifact 版本放在哪裡（E4、E6，2026-10-11）。** 已定，寫在 §8、E09-D002、E01-D006。不釘在 controller 的部署設定，也不釘在 etcd。每次 spawn 取當時的最新；E9 之前是這個 repo 建出的 binary。換版不排程換 incarnation，換 agent 也不重啟正在跑的 worker。策略的 digest 仍是 `StrategyRef.code`。
- **P10** 已在 v0.24 完成：session 的宣告抽成 `mftiko.session.v1`，`Side`、`OrderType`、`TimeInForce` 在 `common.v1`。
- **P12 沒有共同 major 時怎麼收尾（E1-13）。** agent 只能 `Signal`（§4.2）。worker 結束之後，shim 依 S3 等 `Release` 才退出；在那之前，同一個 worker key 的下一個 shim 會因為 socket 還有人服務而起不來（§4.1）。候選：`Release` 也列入跨 major 不變的部分。
- **P13 symbol UID 的寬度與範圍（E02-D003，2026-10-09）。** 已定，寫在 E02-D003 與 §7.3。
  - **已定。** UID 是 SYM 分配的隨機整數：唯一、永不重用，不是單調序號，也不是 Postgres sequence。活躍表與終結表合在一起唯一。UID 跟列一起持久化，重啟與重載都不改它。同一個 ticker 下架再上市拿新的 UID。碰撞時 SYM 重試。契約型別是 `uint32`，範圍 `1..4294967295`（`1..2^32-1`），0 非法。Postgres 欄位是 `bigint`，`CHECK (uid BETWEEN 1 AND 4294967295)`。`symbol_filter` 也拆成活躍表與終結表，列進終結狀態時跟列一起搬。SYM 的 `List` 用 offset＋limit 分頁，跨頁不一致可以接受。`Universe.current` 是 selector，尚未定，不在 E02-D003 的範圍；selector 沒有 UID。NATS subject 不用 UID，見 §7、E04-D055。策略 hook 見 P15。
- **P15 策略 hook 看 ticker 還是 UID（E02-D003，2026-10-16）。** 已定，寫在 E08-D004、E08-D023–E08-D026 與 §9.4 第 8 條。策略 API 一律用 UID：下單、撤單、行情與 TD 事件都是 UID。ticker 只出現在 spec 與策略自己的設定，策略在 `OnInit`、`OnStart` 以 `Resolve` 換成 UID。SDK 只追蹤 `Resolve` 過的商品；事件不因沒見過的 UID 被扣住。
- **P16 NATS 多 region 的拓撲（E4-03，E04-D012）。** 還沒定。候選是 cluster 加 gateway，或 leaf node。這一版 dev 只有一台 server，不開 TLS。跨 region 部署時再定。
- **P17 同一個出口 IP 上多個帳號共用的限速額度（E06-D009）。** 還沒定。Binance 的 request weight 依 IP 計，UM 與 CM 共用下單額度；同一台主機上的 account worker 各自依 `OrderRate` 與 `Usage` 限速，看不到彼此。候選是 TD agent 分配每台主機的額度，或每個帳號一個出口 IP。

## 11. 契約 L：API server ⇄ STS agent 的 session log（草案）

這一節是草案（E14-D001–E14-D015，#436、#437）。`log.proto` 列在 `buf.yaml` 的 `breaking.ignore`（E00-D007），E14 定案時移出。這一節的路徑讓 `api.v1` 的 `info.version` 成為 `2.1.0`；v1.91 加上 `event_log`（§12.1）之後是 `2.2.0`（E20-D007）。v1.97 的帳號欄位把 `api.v1` 加到 `2.3.0`（E21-D027）。v1.98 的 `td_pubkey_unavailable` 把 `api.v1` 加到 `2.4.0`（E21-D039）。v1.100 在原地把 `api.v1` 升到 `3.0.0`（E21-D052）。v1.101 不改 `api.v1`（E21-06b）。v1.102 拿掉 API 設定的 `td_keys`，`api.v1` 仍是 `3.0.0`（E21-D064）。v1.103 的 `GET /scopes` 把 `api.v1` 加到 `3.1.0`（E21-D068）。v1.104 的 `api_id` 查詢把 `api.v1` 加到 `3.2.0`（E21-D072）。
- **傳輸（E14-D010）。** STS agent 讀 shim 寫下的檔案，自己開 HTTP 端點。API server 依該 STS 的 `AgentRecord.log_addr` 連過去。log 不經 NATS。API 仍不連 NATS（E10-D014）。沒有 `log.*`，也沒有 `log.sts.{session_id}`（E10-D015、E10-D030）。
- **檔案仍是唯一來源。** shim 的 S4、策略 SDK、§9 不改（E14-D004、E01-D003、E08-D002）。STS 的 log 留到 spec 被刪（E10-D016）。worker key 是 `sts/<session_id>`。同一個 session 的所有 incarnation 寫同一組檔，路徑不帶 incarnation。
- **認證（E14-D001）。** 一份共用 bearer token。API 的設定存 token。STS agent 只存 SHA-256。token 至少 32 bytes 的隨機值，產生方式比照 E10-D055。一期不開 TLS，也不做 mTLS（E04-D012、E12-D052）。agent 的兩條路徑都要 `Authorization: Bearer`。沒帶，或對不上，回 401，沒有 body。
- **位址（E14-D002）。** `log_addr` 在 STS agent 當選時寫入，與 `host`、`work_dir` 同一個寫入點（§3.2 W7、E10-D092）。值是 `-log-advertise`。沒有給這個旗標時是 `<hostname>:7442`。MD、TD、controller 的 `log_addr` 留空。7442 與現有元件的 port 沒有衝突（`docs/research/session-logs.md`）。
- **找 agent（E14-D015）。** API 讀 spec 的 `sts_instance`，再讀該 instance 當選 leader 的 `AgentRecord.log_addr`。leader 就是選主 lease 上的那一筆（§3.2 W7）。`log_addr` 是空的、`AgentRecord` 不在，或連不上，回 `logs_unavailable`。該 STS 的 region 讀不到時仍是 `region_unavailable`（E10-D014）。session 在 API 的副本裡不存在，回 `not_found`，不去連 agent。URL 是 `http://<log_addr>/v1/...`。
- **路徑。** `session_id` 是 6 個小寫 hex（E10-D007）。`stream` 只是 `stdout` 或 `stderr`；`export` 是另一條路徑，不是 stream 的名字。
  - `GET /v1/sessions/{session_id}/logs/{stream}`
  - `GET /v1/sessions/{session_id}/logs/export`
- **讀取的查詢（E14-D012）。** 恰好一個起點：`from=start`（從留著的最舊位元組）、`tail=<N>`（最後 N 行）、`cursor=<不透明字串>`（從上次的 `next` 接著）。多給或一個都不給，回 400，沒有 body。`from` 只接受 `start`。`N` 是 0 或正整數；最後一行沒有換行也算一行。`follow` 選填，省略表示不跟。`cursor` 不含分號（U+003B）與空白，呼叫端原樣帶回。cursor 怎麼編成位元組是讀取器的事（#438）。
- **讀取的回應。** 200，`Content-Type: application/octet-stream`，沒有 `Content-Length`。body 是一則接著一則的 `Frame`：先一個 protobuf unsigned varint（wire type 0 的 base-128），值是後面那則 Frame 的位元組數，然後是 Frame。`data` 最多 262144 位元組。第一則只帶 `next`（解析出來的起點）。`follow` 時，沒有新位元組就每 15 秒送一則空 Frame（所有欄位都是預設；長度前綴是一個 0）當心跳（E14-D007）。沒有 `follow`、可讀的內容送完，最後一則 `eof` 為真。`follow` 而且 session 在這台 agent 上已是 terminal、檔案讀到結尾，`final` 為真。`follow` 途中 spec 被刪，`removed` 為真。`cursor` 接不上時 `gap` 為真，不帶遺失的位元組數，然後從留著的最舊內容接著讀。送完 `eof`、`final` 或 `removed` 就結束 body。
- **狀態碼（E14-D013）。** 此 agent 的 view 沒有這個 session 的 spec，回 404，沒有 body。同時進行的讀取與匯出超過上限，回 503，帶 `Retry-After`（delay-seconds，正整數），沒有 body。每條 `GET .../logs/{stream}` 與每條 `GET .../export` 各算一個，直到 body 結束。讀取速率的上限只會把送出放慢，不回 503（E14-D007）。
- **匯出（E14-D014、E14-D005）。** agent 直接產出 tar.gz。200，`Content-Type: application/gzip`，`Content-Length` 是 gzip 的位元組數。tar 裡依序是一般檔 `stdout.log`、`stderr.log`、`manifest.json`，沒有目錄。前兩個是該 stream 由舊到新接起來的檔案位元組。`manifest.json` 在最後，是 UTF-8 的 JSON 物件：`stdout` 與 `stderr` 各有 `size`（位元組數）與 `sha256`（該檔位元組的 SHA-256，64 個小寫 hex）。API 的 `GET /sessions/{session_id}/logs/export` 把狀態 200 的 body、`Content-Type` 與 `Content-Length` 原樣轉給呼叫端，不把內容寫到暫存。agent 的 401、503，以及連不上，API 轉成 `logs_unavailable`；404 轉成 `not_found`。
- **對外的 API（契約 A，E14-D011）。** `GET /sessions/{session_id}/logs` 是 `text/event-stream`。認證是契約 A 的 cookie 或 bearer（E10-D009），不是這份 log token。省略 `tail` 表示全部，API 對 agent 送 `from=start`；有 `tail` 就兩邊送同一個行數。`follow` 照傳。`Last-Event-ID` 是 `stdout=<cursor>;stderr=<cursor>`，有它就兩邊用 `cursor` 續接，`tail` 不生效；格式不對回 400 `validation_failed`。兩邊的第一則 `next` 都到了才送第一則 SSE。之後哪條先到就送哪條。事件寫在 `x-mftiko-events`：`log` 是 `LogEvent`（`stream`、`data`），`gap` 是 `LogGapEvent`（`stream`），`end` 是 `LogEndEvent`（`reason`：`eof`、`terminal`、`removed`）。`log` 與 `gap` 帶 `stream`。`end` 不帶 `stream`。任一條 `removed` 就送 `end`，`reason` 是 `removed`。`follow` 時兩邊都 `final` 才送 `end`，`reason` 是 `terminal`。沒有 `follow` 時兩邊都 `eof` 才送 `end`，`reason` 是 `eof`。同一則 frame 又有 `gap` 又有 `data` 時，先 `gap` 再 `log`。`id` 用當時兩個 stream 的 `next`。每 15 秒一行 `: keepalive`，與 `GET /events` 相同（E10-D005）。agent 的空 frame 不轉成 SSE。session 不存在或 agent 回 404 是 404 `not_found`。`log_addr` 空的、連不上、agent 401 或 503 是 503 `logs_unavailable`。region 不可用是 503 `region_unavailable`。
- **上限（E14-D007）。** 同時串流數 16、讀取速率 16 MiB/s 是 flag。一則 frame 256 KiB、follow 的心跳 15 秒寫死，不是 flag。旗標的名字除了 `-log-advertise` 以外，由實作票寫。
- **範圍（E14-D009）。** 只有 STS session worker 的 stdout 與 stderr。`{h}.shim.log`、平台元件、MD 與 TD 的 worker、spec 刪除之後的封存，都不在這一期。
- **時間戳（E14-D004）。** 一期不做 `-t`、`--since`、`--until`。S4 不改。選做是 #444。
- **CLI（E14-D006、E14-D008、E14-D031–E14-D035）。** 命令是 `session logs` 與 `session export-logs`，只對 API 說話（E11-D001）。`--tail` 預設全部。`--latest` 與 session id 互斥，取 `created_at` 最新的一筆；沒有則 exit 12。`--stream` 只在 CLI 過濾，請求不帶 stream 參數。`-f` 有沒有，SSE 在 `end` 之前斷線都帶 `Last-Event-ID` 重連；退避沿用 E11-D030，到 30 秒上限之後再失敗就 exit 2。problem 不重試。`logs_unavailable` 是 exit 22，`td_pubkey_unavailable` 是 exit 23，都接到 `internal/cli/exit.go`。匯出不覆蓋既有檔；暫存寫在目標同一目錄，完整且含 `manifest.json` 才連結過去。截斷或缺少 `manifest.json` 刪掉暫存並 exit 2，不核 sha256。舊 API 沒有這條路徑時（純 404，不是 problem）印 `API 版本太舊`，exit 1。不做 `-t`、`--since`、`--until`。

```proto
// file: mftiko/log/v1/log.proto
syntax = "proto3";

package mftiko.log.v1;

option go_package = "github.com/BullionBear/mftiko/contract/gen/mftiko/log/v1;logv1";

// 契約 L 的一則（草案，E14-D003，PROTOCOL §11）。
// 每一則前面是 protobuf unsigned varint，值是這則序列化之後的位元組數。
// 心跳是一則空的 Frame：所有欄位都是預設，長度是 0。
message Frame {
  bytes data = 1;   // 這一段 log 的位元組，最多 262144。空的表示這則沒有內容。
  string next = 2;  // 這則之後的不透明 cursor。心跳不帶。不含分號（U+003B）與空白。
  bool gap = 3;     // cursor 接不上。不帶遺失的位元組數。
  bool eof = 4;     // 沒有 follow，可讀的內容已經送完。
  bool final = 5;   // follow 中，session 在這台 agent 已是 terminal，而且檔案讀到結尾。
  bool removed = 6; // follow 中，spec 已經不在。
}
```

## 12. 策略事件紀錄（Go SDK、Python SDK，E20）

這一節是策略事件紀錄的檔案格式（E20-D001–E20-D011，#495、#501）。任何 SDK 都寫這個格式：mftiko 的 Go SDK，以及 Python SDK（lynxlinkage/mftik，mftik E07）。開啟時，SDK 把交給策略的每一個輸入、每個 hook 的開始與結束，以及策略送出的下單與讀取，連同時間戳寫進 session volume。用途是事後查看策略收到什麼、做了什麼，以及離線回放（§12.6）。#477（E17）、#478（E18）的延遲分析以它為資料來源（E20-D001）。它是 SDK 自己的功能，不靠 log 欄位約定，與 `ctx.Log()`、shim、§9.1 第 7 條無關（E20-D006）。檔案不是行程之間的契約：寫的是 SDK，讀的是 `dump` 與 SDK 的回放（Go SDK 是 `sdk.Replay`）。C6 不改，`OrderRequest`、`OrderReply` 與 `td.evt` 不加欄位，TD 內部的時間是 E18（E20-D010）。phase 1 只有 Go SDK；Python SDK 在 phase 2 照這一節實作（E20-D009）。mftik 寫的檔案逐 byte 符合這一節，同樣以 `mftiko-eventlog dump`（§12.7）讀，不另有 Python 的 dump（E20-D011，mftik E07-D002）。檔頭、框、kind 與順序（§12.2–§12.5）是每個 SDK 都照寫的；§12.1 的寫入器與 §12.6 的回放寫的是 Go SDK。Go SDK 的格式在 `sdk/eventlog`，寫入器在 `sdk/internal/evlog`。

### 12.1 開關、位置與寫入器

- **開關（E20-D007）。** `SessionSpec.event_log`（§3.6），STS agent 原樣抄進 `InitPayload.event_log`（§6.1）。省略或 `enabled` 為 false 就是關閉，這是預設。契約 A 的 `SessionCreate` 與 `SessionSpecView` 帶 `event_log`。`keep_mb` 是 0–4294967295。開啟紀錄且 `limits.volume_mb` 不是 0 時，保留上限（`keep_mb`，0 就是 256）要比 `volume_mb` 小，否則 400 `validation_failed`。`volume_mb` 省略時用 STS 部署的預設（§8.4，1024），API 不知道它的值；部署把它調到 256 以下時，開啟紀錄的 spec 要自己給比它小的 `keep_mb`。
- **關閉。** SDK 不開寫入器。每個收錄點先判斷才組框：不配置、不讀時鐘、不建目錄、不寫檔。`Report` 沒有 `event_log`。
- **位置（E20-D006）。** `$MFTIKO_VOLUME_DIR/eventlog/{incarnation}-{n}.mel`，目錄 0750，檔 0640。n 從 1 起。同一個 incarnation 回來時，從已有的最大 n 之後接著編，不覆寫（`O_EXCL`）。檔案在 volume 裡：算在 `limits.volume_mb`（超過是 `volume_over_limit`），同一個 session 的下一個 incarnation 看得到前一個的檔，session 結束時隨 volume 打包進 `state_out`（§8.4）。沒有 `MFTIKO_VOLUME_DIR` 時，每個框都算丟掉。
- **寫入器（E20-D006、E20-D007）。** hook 的路徑把框頭與 body 複製進一塊預先配好的 8 MiB ring 就返回，不等磁碟，也不配置。另一個 goroutine 每 100 ms，或 ring 用到 1/4 時，把 ring 寫進檔案。ring 放不下、框比 ring 大、寫入器已關閉時，這個框丟掉並計數，`rec_seq` 照樣用掉（§12.3）。dispatcher 不等寫入器。
- **輪替與保留（E20-D006）。** 一個檔的上限是保留上限的 1/4，介於 64 KiB 與 64 MiB 之間。下一個框會讓檔案超過上限就換新檔；比上限還大的框自己一個檔。開新檔之前，從最舊的檔刪起，不分 incarnation，直到剩下的檔加上一個滿的檔不超過保留上限。保留上限是 `keep_mb`，0 是 256 MiB。正在寫的檔不會被刪。
- **寫不進去。** 建目錄、開檔或寫檔失敗時，那一批框算丟掉。SDK 自己的 log 記一行，同一段失敗只記一次，一秒後再試。
- **關閉寫入器（E20-D005）。** 行程結束前寫 `end`，等 ring 寫完，最多 5 秒，最後一個檔 fsync。`OnInit`、`OnStart` panic 時行程隨 panic 結束；SDK 先寫 `hook_end`、關閉寫入器，再讓 panic 繼續。SIGKILL（§9.7）來不及關閉：ring 裡還沒寫進檔案的框會不見，最多約 100 ms。
- **`Report.event_log`（E20-D007）。** `records` 是已寫進檔案的框數，`dropped` 是沒寫進檔案的（ring 滿、寫檔失敗、關閉之後才到），都從 worker 起算，只在開啟時有（§6.1、§9.2 第 4 條）。

### 12.2 檔頭

每個檔以檔頭開始。數字一律 little-endian，與 `md.f` 的 envelope 相同（§7.1）。

| offset | 長度 | 欄位 | 內容 |
|---|---|---|---|
| 0 | 8 | magic | ASCII `MFTIKOEL` |
| 8 | 2 | `format_version` | 1 |
| 10 | 2 | `header_len` | 整個檔頭的位元組數，從 offset 0 算起 |
| 12 | 4 | `incarnation` | |
| 16 | 4 | `n` | 這個 incarnation 的第幾個檔，從 1 起 |
| 20 | 8 | `created_ns` | 建檔時間，Unix ns，有號 |
| 28 | 2 + k | `session_id` | uint16 長度 k，接 k bytes 的 UTF-8 |
| | 2 + k | `sdk_version` | 同上 |
| | 2 + k | `sdk_commit` | 同上 |

- 三個字串各自最多 1024 bytes，更長就截斷。`sdk_version` 與 `sdk_commit` 是寫這個檔的 SDK 自己的版本與 commit（E20-D011）。Go SDK 寫策略 binary 編進去的 SDK module（`github.com/BullionBear/mftiko`）的版本與 commit：策略在自己的 module 時取依賴的版本，commit 取自 pseudo-version；在這個 repo 建的 binary 用 module 的版本與 `vcs.revision`。Python SDK 寫 mftik 自己的版本與 commit（mftik E07-D003）。取不到就是空字串。這不是策略自己的 release（§9.1 第 7 條），也不是平台的 buildinfo（E20-D008）。
- magic 不對就不是事件紀錄。`format_version` 不認得就不讀這個檔（E20-D008）。
- 第一個框從 offset `header_len` 開始。之後加的檔頭欄位接在 `sdk_commit` 後面，讀取端依 `header_len` 跳過不認得的部分，`format_version` 不變。

### 12.3 框

檔頭之後是一個接一個的框。框頭固定 40 bytes，接 body。

| offset | 長度 | 欄位 | 內容 |
|---|---|---|---|
| 0 | 4 | `len` | 這個欄位之後的位元組數：36 加 body 的長度 |
| 4 | 2 | `kind` | §12.4 |
| 6 | 2 | `flags` | 依 kind |
| 8 | 8 | `rec_seq` | uint64，同一個 incarnation 從 1 起，每個框加 1 |
| 16 | 8 | `recv_ns` | int64，依 kind；沒有是 0 |
| 24 | 8 | `t_ns` | int64，依 kind；沒有是 0 |
| 32 | 8 | `ref` | uint64，依 kind；沒有是 0 |
| 40 | `len` − 36 | body | 依 kind |

- 時間是 Unix ns，取自牆鐘（Go 的 `time.Now()`）。
- `rec_seq` 依寫進 ring 的順序給號。丟掉的框也用掉一個號，所以缺號就是缺框：ring 滿、寫檔失敗，或檔案被保留上限刪了。
- `len` 小於 36 或大於 64 MiB 是損壞，這個檔讀到這裡為止。檔案在一個框中間結束（行程在寫的時候被殺）時，前面的框照常讀。
- 讀取端依 `len` 跳過不認得的 kind（E20-D008）。kind 的號碼與意思只增不改。

### 12.4 kind

body 是 SDK 收到或送出的 bytes，原樣寫進去，熱路徑不解碼、不重編碼、不轉 JSON（E20-D002）。例外都不在 hook 的熱路徑上：`init` 拿掉 NATS 憑證，`resolve` 的 `SymbolInfo` 由 SDK 重新編碼，`order_call` 與 `read_call` 是下面的短版面，`end` 是計數。

| kind | 名稱 | `recv_ns` | `t_ns` | `ref` | `flags` | body |
|---|---|---|---|---|---|---|
| 1 | `init` | `Init` 到 worker | `OnInit` 開始 | `Context.Rand()` 的 seed | 0 | 8 bytes 的 cloid 計數器，接 `InitPayload` 拿掉欄位 9（`nats`） |
| 2 | `start` | `Start` 到 worker | `OnStart` 開始 | 0 | 0 | `StartPayload` 原樣 |
| 3 | `bindings` | `Live` 或 `Command` 到 worker | 套用完 | 0 | 1：經 `Relay` 的 `Command`；0：`Live` | `stsctl.Bindings` 原樣 |
| 4 | `resolve` | 回答的時間 | 呼叫的時間 | 0 | outcome | uint16 長度加 ticker，接 `SymbolInfo`（OK）或錯誤文字 |
| 5 | `md_feed` | NATS callback 放進 MD ring | hook 開始 | 0 | 0 | `md.f` 的 envelope 加 payload 原樣（§7.1） |
| 6 | `md_book` | NATS callback 放進 MD ring | 交給本地 book 的開始 | 0 | 0 | `orderbook_delta` 的 envelope 加 payload 原樣 |
| 7 | `td_event` | 收到 | hook 開始 | `api_id` | 0 | `td.evt` 的 `AccountEvent` 原樣 |
| 8 | `td_view` | 回覆到 | hook 開始 | `api_id` | 0 | 8 bytes 的請求世代（E08-D054），接 `ViewReply` 原樣 |
| 9 | `order_reply` | 回覆到，或請求失敗 | hook 開始 | call id | outcome | `OrderReply` 原樣（OK）或錯誤文字 |
| 10 | `read_reply` | 回覆到，或請求失敗 | hook 開始 | read id | outcome | `ViewReply`、`FetchReply` 原樣（OK）或錯誤文字 |
| 11 | `timer` | 放進 TD buffer | hook 開始 | timer id | 0 | 空 |
| 12 | `post` | 放進 TD buffer | hook 開始 | post id | 0 | 空 |
| 13 | `stop` | dispatcher 開始收尾、停下 MD | c4 要 `OnStop` | 0 | 1：`StopDeliver`；2：`StopHung`；4：`StopKeepTD` | 空 |
| 14 | `onstop` | c4 要 `OnStop` | `OnStop` 開始 | 0 | 0 | 空 |
| 15 | `hook_end` | 0 | hook 返回 | 輸入的 `rec_seq` | 0：返回；1：panic；2：回傳錯誤 | panic 的值或錯誤文字 |
| 16 | `order_call` | 0 | 呼叫的時間 | call id | 操作 | 帳號、世代與 cloid |
| 17 | `order_publish` | 0 | `PublishRequest` 返回 | call id | 0 | 送出的 `OrderRequest` |
| 18 | `read_call` | 0 | 呼叫的時間 | read id | 讀取的種類 | uint16 長度加 subject，接送出的請求 |
| 19 | `end` | 0 | 關閉的時間 | 0 | 0 | 8 bytes 的丟棄數 |

- **輸入。** `init`、`start`、`md_feed`、`md_book`、`td_event`、`td_view`、`order_reply`、`read_reply`、`timer`、`post`、`onstop` 是 hook 的輸入：在 hook 執行前寫，`t_ns` 是 `hook_start_ns`（E20-D003、E20-D005）。hook 返回後寫 `hook_end`，`ref` 是輸入的 `rec_seq`，`t_ns` 是 `hook_end_ns`。hook 沒有返回（HUNG，或行程在 hook 裡結束）就沒有 `hook_end`。`OnInit`、`OnStart` 回傳錯誤是 `hook_end` 的 2。
- **`init` 的 body。** 前 8 bytes 是 `Init` 當時 cloid 產生器的計數器，也就是下一個要發的號：`ts_ms` 減 cloid 的 epoch 在高位，seq 在低 10 位（§2、E08-D014）。之後是 `InitPayload` 的 bytes，只拿掉欄位 9（`nats`，session 的 user JWT 與 NKey seed），其餘原樣。`ref` 是 `Context.Rand()` 的 seed：每個 worker 抽一次，`Context.Rand()` 是以它建的 `math/rand/v2` PCG（第二個 seed 是 0）。
- **outcome**（`resolve`、`order_reply`、`read_reply` 的 `flags`）：0 OK、1 沒有 responder、2 逾時、3 取消、4 其他錯誤、5 不在 `OnInit`、`OnStart` 裡、6 找不到商品、7 session 正在結束。5–7 只出現在 `resolve`，是 SDK 自己的回答。不是 0 時 body 是錯誤文字。
- **`order_call`。** `flags` 的低 8 位是操作：1 `Submit`、2 `Cancel`、3 `BatchCancel`、4 `RequestRecon`。0x100 是 `FromBatch`，標在 `BatchCancel` 依 `cancel_batch` 拆出的每一批（E06-D031）；`cancel_batch` 是 1 時每一批是 `Cancel`，flags 是 2 \| 0x100。body 是 `api_id`（int64）、`submit_gen`（uint64，`Submit` 記下的 `td.view` 世代，E08-D054；其餘是 0）、個數 n（uint16），再接 n 個 uint16 長度加 `client_order_id`。`RequestRecon` 的 n 是 0。`t_ns` 是產生 cloid 用的時間。
- **`read_call` 的 `flags`。** 1 `Tape`、2 `BookSnapshot`（`md.view`，請求是 `ViewRequest`），3 `FetchKlines`、4 `FetchOpenInterest`（`md.fetch`，請求是 `FetchRequest`）。本地訂單簿自己要的快照（E08-D057）也是 2。
- **`stop` 的 `flags`。** `StopDeliver` 表示收尾會交付 TD buffer：`DONE`、`FAILED`，而且 c4 的期限還沒到（E08-D003）。沒有它就不交付，例如 `CRASHED`。`StopHung` 是 watchdog：某個 hook 超過 `hook_timeout_s`，`recv_ns` 與 `t_ns` 都是觸發的時間（E20-D005）。`StopKeepTD`（4）跟 `StopDeliver` 一起標：`td.order` 與 `td.evt` 留到 `OnStop` 返回，`Cancel` 與 `BatchCancel` 放行，結果在 `onstop` 的 `hook_end` 之後交付，然後才退訂（E08-D067）。沒有這旗標的舊檔是退訂之後才交付，`OnStop` 不能撤單。
- **`end` 的 body。** uint64，到寫 `end` 時丟掉的框數。

### 12.5 順序

- 框的順序就是寫進 ring 的順序。dispatcher 一次跑一個 hook，所以輸入的順序就是交付給策略的順序（E20-D003）。hook 裡策略的呼叫（`resolve`、`order_call`、`read_call`）在它的輸入與 `hook_end` 之間。
- 不在 dispatcher 上寫的框插在寫的當下：`order_publish`（送出的 goroutine）、`bindings`（套用的 goroutine）、帶 `StopHung` 的 `stop`（watchdog）。
- `order_call`、`order_publish`、`order_reply` 以 call id 對上，`read_call` 與 `read_reply` 以 read id 對上，兩者各自從 1 起。`BatchCancel` 的每一批有自己的 call id，連號，`call_ns` 相同。`RequestRecon` 沒有 `order_publish` 與 `order_reply`，它的回覆是 `td_view`。`OnStart` 之後 SDK 自己送的第一個 Recon 不是策略的呼叫，沒有 `order_call`，回覆也是 `td_view`。`td.view` 請求失敗、退避重問的那幾次沒有框。
- 計時器依建立的順序從 1 編號：每一次 `After` 是一個新的計時器，本地訂單簿重要快照的計時器也算。Post 依呼叫的順序從 1 編號（E20-D004）。
- MD 只記交給 hook 或本地 book 的那一則。prehook 因 `recv_window_ms` 丟掉的、壞 envelope、沒有 hook 的 topic 都不記（E20-D003）。
- 收尾是 `stop`；有 `StopDeliver` 時，接著是交付的 TD 輸入與它們的 `hook_end`；然後是 `onstop` 與它的 `hook_end`。有 `StopKeepTD` 時，其後是 `OnStop` 撤單的結果與它們的 `hook_end`（E08-D067）。最後是 `end`（E20-D005）。HUNG 時卡住的 hook 沒有 `hook_end`，也沒有 `onstop`。沒有 `end` 表示行程沒有關閉寫入器，例如 SIGKILL。

### 12.6 回放

- `sdk.Replay(s, dir, opt)` 讀 `dir`（session volume 的 `eventlog/`）裡一個 incarnation 的框，預設是最新的，在呼叫端的 goroutine 上依紀錄的順序執行每一個輸入的 hook（E20-D004、E20-D009）。不連 NATS、不經 C4。回放要策略自己的程式，所以由策略的測試呼叫；`s` 是新建的值，與 worker 建的一樣。第一個框不是 `init` 就不回放。
- 注入：`Context.Now()` 是紀錄的 `hook_start_ns`，`Context.Rand()` 以 `init` 的 seed 建。Resolve、`td.order`、`td.view`、`md.view`、`md.fetch` 依紀錄回答，錯誤以同一個 sentinel 重建（`errors.Is` 對得上）。`After` 不排程，計時器與 Post 在紀錄的位置執行同號的那一個。`bindings` 在紀錄的位置套用。cloid 從 `init` 的計數器起，依 `order_call` 的 `t_ns` 取號。
- 比對：策略送出的 `order_call`（操作、call id、`api_id`、`submit_gen`、cloid）、`order_publish`（protobuf 相等）、`read_call`（種類、subject、請求）、Resolve 的 ticker 與次數，以及每個 hook 的結束方式（返回、panic 的值、錯誤文字）。差異寫在 `ReplayReport.Mismatches`，空的表示輸出逐筆相同。`ReplayReport` 另有 `Inputs`（重跑的輸入數）、`Skipped`（沒有 `hook_end` 的輸入，不重跑）、`Missing`（`rec_seq` 的缺號數）、`Orders` 與 `Reads`（比對的呼叫數）。
- 不重現的：SYM 的 `changed` 更新（`Info` 只回 Resolve 當時的那一列）；TD hold 滿了的 `FAILED`（E08-D041）。有缺號時，回放可能因為少了輸入而不同。從策略自己的 goroutine 呼叫 `Post`，號碼可能跟紀錄不同。`bindings` 是套用之後才寫的，回放套用的位置可能比 worker 晚。
- cloid 的計數器一個行程一顆（E08-D011），一個 worker 行程只跑一個 session，所以 `init` 記下的計數器就夠。

### 12.7 dump

- `mftiko-eventlog dump [-incarnation N] PATH...` 把事件紀錄印成 JSON lines，寫到 stdout（`sdk/eventlog/dump`，E20-D002）。PATH 是 `eventlog/` 目錄或一個 `.mel` 檔。目錄依 incarnation、再依 n 的順序印，`-incarnation` 只印那一個 incarnation。`-version` 印版本。目錄裡有讀不了的檔（不是事件紀錄、`format_version` 不認得、框損壞）時，目錄裡其餘的檔照印，命令以 1 結束。
- 每個檔先一行檔頭：`file`、`format_version`、`incarnation`、`n`、`created_ns`、`session_id`、`sdk_version`、`sdk_commit`。
- 每個框一行：`rec_seq`、`kind`，以及這個 kind 的時間戳，各用自己的名字。輸入是 `recv_ns` 與 `hook_start_ns`，`order_reply`、`read_reply` 的 `recv_ns` 叫 `reply_ns`。`resolve` 是 `call_ns` 與 `reply_ns`，`order_call`、`read_call` 是 `call_ns`，`order_publish` 是 `publish_ns`，`hook_end` 是 `hook_end_ns` 與 `input`（輸入的 `rec_seq`），`bindings` 是 `recv_ns` 與 `applied_ns`，`stop` 是 `stop_ns` 與 `onstop_asked_ns`（`hung` 時只有 `stop_ns`），`end` 是 `end_ns`。
- 其他欄位依 kind：`seed`、`cloid_slot`、`payload`（`init`、`start`）、`bindings`、`from_command`、`ticker`、`info`、`outcome`、`error`、`ending`（`returned`、`panic`、`error`）、`panic`、`deliver`、`keep_td`、`hung`、`dropped`、`call`、`op`、`batch`、`api_id`、`submit_gen`、`cloids`、`gen`、`read`、`read_kind`、`subject`、`timer`、`post`、`event`、`request`、`reply`。MD 的 envelope 拆成 `md_ts_ns`、`conn_epoch`、`seq`，payload 在 `event`。protobuf 以 protojson 印，用 proto 的欄位名。
- body 解不開時，原始 bytes 以 base64 印在 `body`，旁邊是 `decode_error`。`read_reply` 依前面同一個 read id 的 `read_call` 解碼，那個框不在印出的檔裡時也是這樣。檔案斷在框中間或框損壞時，最後一行是 `{"file","error"}`；斷在框中間不算失敗。
- `mftiko-eventlog` 不隨伺服器或 CLI 的 tarball 發佈，以 `go install github.com/BullionBear/mftiko/cmd/mftiko-eventlog@<版本>` 取得（E20-D009）。策略的 binary 只 link `sdk/eventlog`，不帶 JSON 編碼器（E20-D002）。

## 13. MD worker 的實作契約（E24）

給自己實作 MD 的作者（#571）。照這一節寫的程式就是合格的 MD worker，不限語言，也不必用 mftiko 的 library（E24-D001）。體例比照 §9：**必須**是平台依賴的行為，**建議**是做法；別節已有的規則只指過去。相容規則同 §1：同一個 major 只加不改，不認得的欄位要能容忍。

### 13.1 宣告

session spec 的 `sources` 列出要用的實作，feed 以 `source` 指名；沒寫的用內建（E24-D002）。交易員寫的 session 檔：

```yaml
sources:
  - name: sbe
    repository: ghcr.io/desk/binance-sbe-md
    ref: sha256:0123…       # tag 也可以，API 解析成 digest 才寫進 spec
    params: {streams: [trade, bestBidAsk]}
    api_id: 4711            # 選填：這個實作要用的交易所憑證（E24-D006）
feeds:
  - {feed: bestquote.Binance_Spot_BTCUSDT, md_instance: md-tw-1, source: sbe}
  - {feed: kline_1m.Binance_Spot_BTCUSDT, md_instance: md-tw-1}
```

- `source_id` 由 API 在建立 session 時算好寫進 spec：`repository LF code LF api_id LF params` 的 SHA-256，取前 16 個 hex；`params` 是壓縮後的 JSON，不重排 key。其他元件只抄（E24-D003、E24-D018）。
- 同一個 instance 上，`source_id` 相同的需求共用一個 worker，worker key 是 `md/src/<source_id>`。
- API 檢查 repository 在 allow 清單、manifest 的 `kind` 是 `md.conn`、`contracts` 齊全；controller 照 §3.3 N1 推導，把 `SourceDecl` 原樣抄進 `DemandEntry.source`。
- MD agent 不檢查宣告了 source 的 feed 的 venue 與 topic。它只負責放置、拉起、共用與 linger、收養、重拉，並把 worker 的 `Report` 翻成 ack。
- 一個 session 的 feed key 不能重複，所以同一個 feed 一次只能用一個 source；要比較兩個實作就開兩個 session。
- worker 還沒起來時，ack 的 `reason` 說明在等什麼（DECISIONS E24-D015）：

  | 狀態 | `reason` | 意思 |
  |---|---|---|
  | `PENDING` | `artifact_pulling`、`artifact_unavailable` | artifact 還沒拉好，繼續重試 |
  | `REJECTED` | `artifact_bad_manifest`、`artifact_wrong_kind`、`artifact_contracts_mismatch`、`artifact_platform_mismatch`… | 這個 digest 不能用，換 digest 才會好 |
  | `REJECTED` | `artifact_not_found`、`artifact_unauthorized` | registry 沒有這個 digest，或帳密不對。修好之後開新的 session |
  | `REJECTED` | `sources_not_enabled` | 這個 MD instance 沒有開啟自訂實作 |
  | `PENDING` | `account_not_found`、`credentials_other_key`、`credentials_other_account`、`credentials_unreadable` | `api_id` 的憑證還沒投影過來，或解不開。API 會補投影或重封；等不到就由 `deps_timeout_s` 結束 |
  | `PENDING` | `credentials_not_enabled` | 這個 MD instance 沒有 seal key。經 API 建立的 session 不會走到這裡：建立時就回 422 |

- **交易所憑證（E24-D006、E24-D020）。** 有 `api_id` 的 source，worker 從 `Init.credentials` 拿到 `key_type`、`key`、`secret`、`passphrase`；沒有的就不設這個欄位。憑證換了，worker 會被停掉再以新的 `Init` 拉起。憑證拿不到時不會有 worker 在跑，包括原本在跑的。明文只在 agent 與 worker 的記憶體裡，worker **不得**寫進 log 或檔案。

### 13.2 打包與環境

1. **必須**以 §8 的 OCI 格式打包，`kind` 是 `md.conn`，`contracts` 包含 `worker.v1`、`mdctl.v1`、`md.v1`。執行時需要的東西全部放進 artifact，不得假設主機上有任何語言的 runtime。單一 binary 用 `mftiko-pack -kind md.conn -bin`；其他語言用 `-dir`，把直譯器與套件一起放進目錄（E24-D017）。
2. **必須**從 §5.4 的環境變數取得身分與 NATS 位址，不得覆蓋 `MFTIKO_*`。宣告的 worker 沒有 `MFTIKO_NATS_CREDS`：憑證在 `Init` 裡。
3. **必須**讓自己開的子進程跟著 worker 一起結束（§4.3）。
4. **建議**把診斷 log 以一行一個 JSON 寫到 stderr，欄位同 §9.1 第 7 條。不得把憑證寫進 log。

### 13.3 C4：fd 3

1. frame 與流程同 §5.1、§5.2。`Hello.kind` 是 `conn`，`Hello.contracts` 與 manifest 相同。
2. 收到 `Init`：解析 payload、連上 NATS，回 `Done(INIT, ok)`。設定不合法就 `Done(INIT, false)`、以 `INIT_FAILED` 結束，原因不得帶憑證。
3. 收到 `Start`：回 `Done(START, ok)`，再送 `Stage(running)`。**不必**等交易所連上；連上與否由 `Report` 表達。
4. **`Beat` 必須每 1 秒一則**，由不會被行情處理阻塞的執行緒送。宣告的 worker 超過 30 秒沒有 `Beat`，agent 停掉它再重拉（E24-D008）。
5. 收到 `Stop` 或 SIGTERM：`Exiting(DONE)`、`Stopped(true)`、exit 0。**必須**在 `grace_ms` 內完成。
6. fd 3 讀到 EOF：shim 已經不在，**必須**自己結束。

### 13.4 C5：`mdctl.v1`

1. `Live.payload` 是 `Desired`：這個 worker 該有的 feed 的**完整清單**，不是增量。清單是所有 `atoms[].feeds` 的聯集，每一筆是 `<topic>.<ticker>`，以第一個 `.` 切開。多出來的訂，少掉的退。套用之後**必須**送 `Applied`，原樣帶回 `digest`。收到第一份之前不訂任何東西。
2. `Report` 是**完整快照**，有變化就送。**必須**列出清單上每一個 feed 的狀態：

   | 狀態 | 什麼時候用 | 平台的反應 |
   |---|---|---|
   | `SUBSCRIBED` | 來源已經接受這個訂閱 | ack 是 `READY`。全部項目都 `READY` 才放行策略的 `Start` |
   | `PENDING`，加 `reason` | 還在連線或重連，或商品目前不是 `TRADABLE` | `Start` 之前繼續等，直到 `deps_timeout_s`；已經 `Start` 的 session 繼續跑 |
   | `REJECTED`，加 `reason` | 這個實作不支援這個 topic 或商品，重試也沒有用 | session 以 `deps_failed` 結束。暫時的錯誤**不得**用它 |

3. **`conn_epoch`**：與來源的連線每建立一次就取下一個號碼，第一次是 `InitPayload.conn_epoch + 1`。**必須**先送出帶新號碼的 `Report`，才用它發行情；撥不上不消耗號碼。有多條連線時共用同一個計數器，一條重連只換它自己那些 feed 的號碼。
4. **建議**回報 `bus_up`（E12-D062）：NATS 斷線時平台才看得到。

### 13.5 C6：發佈行情

1. 以 `InitPayload.nats` 的 `user_jwt` 與 `seed` 連 `MFTIKO_NATS_URL`，reply inbox 的前綴設成 `inbox_prefix`。
2. 發到 `{feed_prefix}.{topic}.{ticker}`。`feed_prefix` 由 `Init` 給，**不得**自己組（E24-D004）。
3. 每則訊息是 40 bytes 的 envelope 加 `md.v1.FeedEvent`（§7.1）：
   - `md_ts_ns` 是發佈的時間。SDK 用它丟掉太舊的行情。
   - `seq` 以 `(feed, conn_epoch)` 計，從 1 起，**必須**連續。換了 `conn_epoch` 就從 1 重來。feed 離開清單又回來而連線沒換，就接著數，不從 1 重來。
   - `digest` 是 payload 的 xxHash64，seed 0。
4. **每一則都必須帶 `uid`。** 以 `sym` 的 `GetRequest` 查（§7.3），並訂 `sym.v1.changed.{venue}.{category}`：商品下架再上市會換 UID。查不到是 `REJECTED`；`sym` 暫時沒有回應是 `PENDING`。
5. 數字的單位照 E02-D003，數量是張數乘 `contract_size`。來源沒有的 optional 欄位不設，**不得**填 0 或 NaN。`exch_ts_ns` 是交易所的時間，來源沒給就是 0。
6. 事件只用 `md.v1` 現有的種類。交易所自己的編碼（例如 SBE）由 worker 解開，不透傳（E24-D013）。

### 13.6 C6：`md.view`

每個 `SUBSCRIBED` 的 feed，**必須**在 `{view_prefix}.{topic}.{ticker}` 上回答 `ViewRequest`。`view_prefix` 同樣由 `Init` 給。feed 從清單移除就退訂。

| topic | 回覆 |
|---|---|
| `trade`、`aggtrade`、`liquidation` | `TapePage`：由新到舊，依 `limit`、`before`、`since_ns` 分頁（§7.1）。留多久由實作決定，但 `head`、`more`、`continuous_since_ns`、`gaps` **必須**照實 |
| `orderbook_delta` | `BookSnapshot`：目前的 book，帶它套用到的 `(conn_epoch, seq)`。還沒同步好回 `not_synced` |
| 其他 | `error` 是 `unsupported` |

一則回覆不得超過 NATS 的 1 MiB，內建的做法是一頁約 900 KiB（E04-D039）。`limit` 是 0 表示 1000，超過 5000 回 `invalid`。

### 13.7 `orderbook_delta`

1. 每個 `conn_epoch` 的第一則，以及每次重新同步之後，**必須**是 `reset` 為 true 的完整 book。
2. 之後是增量：價位對到新的數量，`qty` 是 0 表示刪除。不得漏掉中間的變動；補不回來就重新同步，再送一則 `reset`。
3. SDK 發現 `seq` 跳號時會來要 `BookSnapshot`。答不出快照的實作**不得**接受這個 topic。
4. 價位以 `price_tick` 為單位取整數比對，不比浮點數：99.99 與 99.99000000000001 是同一個價位。

### 13.8 proto 的擴充

`mdctl.InitPayload` 的 15 留給 selector（#208）。

```proto
// mftiko/session/v1/session.proto
message SourceDecl {
  string name = 1;       // spec 內唯一，FeedDecl.source 引用它
  string id = 2;         // source_id，API 填
  string code = 3;       // OCI image digest（"sha256:…"）
  string repository = 4; // 含 host 的完整路徑
  bytes params = 5;      // 作者自己的設定，平台不解讀
  int64 api_id = 6;      // 0 = 不需要交易所憑證
}
// SessionSpec：repeated SourceDecl sources = 18;
// FeedDecl：   string source = 3;  // SourceDecl.name；空的是內建

// mftiko/state/v1/state.proto
// DemandEntry：mftiko.session.v1.SourceDecl source = 12;  // 只有 feed 項目；不設是內建

// mftiko/mdctl/v1/mdctl.proto
// InitPayload：
//   bytes params = 16;
//   string feed_prefix = 17;          // md.v1.f.{inst}.{source_id}
//   string view_prefix = 18;          // md.v1.view.{inst}.{source_id}
//   NatsCredentials nats = 19;
//   Credentials credentials = 20;     // SourceDecl.api_id 指到的憑證
message NatsCredentials {
  string user_jwt = 1;
  string seed = 2;         // NKey seed，只在進程記憶體裡
  string inbox_prefix = 3; // _INBOX_md_{source_id}
}
message Credentials {
  string key_type = 1; // hmac | ed25519
  string key = 2;
  string secret = 3;
  string passphrase = 4;
}
```

`InitPayload` 的 `venue`、`route`、`n`、`url`、`book_buffer_*`、`tape_*` 是內建實作的設定。宣告的 worker 收到的是空值，不解讀；`md_instance` 與 `conn_epoch` 照用。

### 13.9 conformance 測試

```
mftiko-conformance -plane md [-feeds F,F] [-refused F] [-params JSON] [-credentials 檔案]
                   [-disrupt 指令] [-wait 30s] [-env K=V]... [-json 路徑] -- <worker argv>
```

黑箱測試（E24-D007、E24-D019），回報格式與 exit code 同 §9.8。它是假的 shim，加上內嵌的 nats-server（照 `Init` 給的憑證管權限）與 SYM 的替身（表在記憶體裡）。行情由 worker 自己帶來：真的來源，或作者用 `-params` 指過去的模擬器。所以它不判斷價格對不對，只判斷策略、SDK 與 MD agent 能不能依靠這個 worker。

- `-feeds` 預設是 `trade.Binance_Spot_BTCUSDT,orderbook_delta.Binance_Spot_BTCUSDT`。每一個都要在 `-wait` 之內發出行情。商品的規格由測試給，都是 `TRADABLE`。
- `-refused` 是 worker 必須拒絕的 feed，預設是不存在的 topic。
- `-disrupt` 是讓 worker 與來源斷線的 shell 指令，`$WORKER_PID` 是 worker 的 pid。沒給就略過 `reconnect`，回報是 `skip`，不算失敗。
- `-credentials` 是 `{"key_type","key","secret","passphrase"}` 的檔案，放進 `Init.credentials`。

| 檢查 | 內容 |
|---|---|
| `control` | `Hello` 的 `kind` 與 `contracts`；`Init`、`Start` 的 `Done`；`Stage` |
| `feeds` | 清單上每個 feed 都有狀態；`Applied`；第一個 `conn_epoch`；`-refused` 是 `REJECTED` 且有 `reason` |
| `envelope` | 版本、`digest`、`md_ts_ns`；`seq` 從 1 起且連續；`conn_epoch` 先報再用 |
| `events` | `uid`；事件種類與 topic 相符；沒有 NaN 與 Inf |
| `book` | 每個 `conn_epoch` 的第一則是 `reset` |
| `snapshot` | `BookSnapshot` 與增量套出來的 book 相同 |
| `tape` | 順序、分頁、`limit`、`since_ns`；內容與發佈過的相同 |
| `view` | 其他 topic 回 `unsupported` |
| `halt` | 商品暫停是 `PENDING` 且有 `reason`，恢復後再發佈 |
| `relist` | 商品換了 UID 之後，行情與 `BookSnapshot` 都帶新的 |
| `resubscribe` | 移出清單就停止發佈與回答；加回來再發佈 |
| `reconnect` | 新的 `conn_epoch`；`seq` 從 1；book 重新 `reset`；tape 照實說中斷 |
| `beat` | 至少每 2.5 秒一次 |
| `permissions` | 沒有對權限以外的 subject 發佈或訂閱 |
| `secrets` | stdout、stderr 沒有憑證 |
| `stop`、`sigterm`、`eof` | 三種結束的方式：`Exiting`、`Stopped`、exit code、期限 |
| `bad_init` | 看不懂的 `Init` 是 `Done(INIT, false)`、`INIT_FAILED`、exit 10 |

內建的 `mftiko-md-conn`、`examples/md/python`、`examples/md/go` 與 `examples/md/binance-sbe` 都通過同一套，CI 每次都跑。

### 13.10 選用的 Go library

`sdk/md` 做掉這一節裡與來源無關的部分：C4、`mdctl`、NATS、SYM、`conn_epoch` 與 `seq`、envelope、`uid`、tape、`md.view` 與 book 的快照。作者只寫 `Source`：接受哪些 feed，以及撥號、訂閱、解碼（E24-D010、E24-D021）。內建的 worker 用的是同一個 `Publisher`。不用它、或用別的語言寫，效力相同。

- 一條連線是一個 `Link`，由 `Dial` 取得，號碼在它回傳之前已經報出去。多條連線可以並存。
- **不留缺口地換連線**：先撥好新的、訂好、對齊之後呼叫 `Link.Take`，feed 從那一刻起由新的連線發佈，`seq` 從 1 重來，book 要先送 `reset`。舊連線之後發的一律丟掉。這樣換的時候 tape 沒有 `gaps`，因為沒有漏；先斷再接的，`gaps` 由 library 記。
- 一個 feed 不會回到較小的 `conn_epoch`：接手的連線斷掉而舊的還在時，它等下一條連線（E24-D022）。
- 範例是 `examples/md/go`；接真的交易所、換連線不留缺口的是 `examples/md/binance-sbe`。

## 14. TD worker 的實作契約（E24）

照這一節做就能接自己的交易端，不需要 mftiko 的程式庫（E24-D011、E24-D027）。訊息的定義在 §6.3、§7.2，這裡只寫作者要做什麼。「必須」不做到，策略會算錯部位或重複下單。

### 14.1 宣告

TD 的實作宣告在帳號上，不在 session spec：同一個 `(td_instance, api_id)` 只有一個 worker，多個 session 共用它（E24-D011）。

```yaml
name: ib-main
kind: IBKR                 # 不是內建的種類，所以要寫 exchange（E24-D024）
exchange: ibkr
exch_account_uid: U1234567
worker:
  repository: ghcr.io/desk/ibkr-td
  ref: v3                  # tag 或 digest，API 解析成 digest 才存
  params: {host: 10.0.0.5, port: 7497}
```

- API 檢查 repository 在 allow 清單、manifest 的 `kind` 是 `td.account`、`contracts` 齊全。
- TD agent 不解讀種類與商品。要能跑，TD instance 必須開啟 `-declared-workers`（E24-D026）。
- worker key 仍是 `account/{api_id}`。需求、linger、收養、重拉與內建的相同（§6.3）。
- 換 `worker` 等於換一個 incarnation；新的 artifact 拉好之前，舊的繼續跑（E24-D025）。
- ack 的 `reason` 除了 §6.3 原有的，另有：

  | 狀態 | `reason` | 意思 |
  |---|---|---|
  | `REJECTED` | `workers_not_enabled` | 這個 TD instance 沒有開啟自訂實作 |
  | `PENDING` | `artifact_pulling`、`artifact_unavailable` | artifact 還沒拉好，也沒有舊的可以跑 |
  | `REJECTED` | `artifact_…` | 這個 digest 不能用，也沒有舊的可以跑。原因同 §13.1 |
  | `READY` | `worker_update: <原因>` | 舊的還在跑，新的還沒準備好 |

### 14.2 打包與環境

同 §13.2，但 `kind` 是 `td.account`，`contracts` 包含 `worker.v1`、`tdctl.v1`、`td.v1`。

### 14.3 C4：fd 3

1. frame 與流程同 §5.1、§5.2。`Hello.kind` 是 `account`，`Hello.contracts` 與 manifest 相同。
2. `Init`：解析 payload、連上 NATS，開始回答 `td.view`（§14.7），回 `Done(INIT, ok)`。設定不合法就 `Done(INIT, false)`，以 `INIT_FAILED` 結束，原因不得帶憑證。
3. `Start`：連上交易所、跑完第一次 recon，送出 `state` 是 `READY` 的 `Report`，**然後**才回 `Done(START, ok)`、開始服務 `td.order`。連不上就在期限內重試，期間可以送沒有 `state`、只有 `reason` 的 `Report` 說明在等什麼。
4. `Beat` **必須**每 1 秒一則，由不會被下單或交易所阻塞的執行緒送。超過 10 秒沒有，agent 停掉它再重拉。
5. `Stop` 或 SIGTERM：停止服務 `td.order`，`Exiting(DONE)`、`Stopped(true)`、exit 0，在 `grace_ms` 內完成。**不得**因此撤單：單屬於策略。
6. fd 3 讀到 EOF：shim 已經不在，**必須**自己結束。
7. 重試也沒有用的結束，`Exiting.reason` 用這幾個字串，agent 就不重拉，ack 是 `REJECTED`：`auth`（交易所拒絕憑證）、`hedge_mode`（帳號是雙向持倉）、`kind_unsupported`。其他原因會以退避重拉，連續 10 次之後放棄。

### 14.4 C5：`tdctl.v1`

1. `InitPayload` 給 `api_id`、`kind`、`td_instance`、`credentials`、`nats`，以及宣告的 `params`。`rest_url`、`stream_url`、`simulated` 是這個 instance 依種類設定的 host，沒有設定就是空的，用自己的預設。
2. `Report` 是**完整快照**，有變化就送：`state`、`reason`、`reconciled_at_ns`、`first_submit_ns`。每次 recon 都送一則。
3. `first_submit_ns` 是這個 incarnation 下過單的商品與第一次下單的時間。一個商品的第一筆單，**必須**先送出含它的 `Report` 再送單：PMS 從那個時間開始對帳（E21-D009）。`Report` 送不出去不擋單。
4. `Live` 目前沒有內容，收到照樣回 `Applied`。

### 14.5 C6：`td.order.{td_instance}.{api_id}`

回覆只有「收下了」與「本地拒絕」。收下的單，之後的一切都從 `td.evt` 說；本地拒絕的，什麼都沒送出，也**不得**發 `td.evt`。

**下單：**

1. **`client_order_id` 是冪等的 key。** 同一個 incarnation 裡見過的：內容相同就回原本那一則回覆，內容不同回 106。兩種都**不得**再送一次。原本是本地拒絕的，再送仍是同一個拒絕。至少記住最近 24 小時或 10 萬筆，先到者；過期之後，還活著的單仍不得重送。
2. 內容比 `uid`、`side`、`order_type`、`qty`、`quote_qty`、`price`、`tif`、`reduce_only`、`params`，不比 `session_id` 與 `recv_window_ms`。數量與價格以商品的刻度比，不比浮點數。
3. recon 取回的活單也算見過：重疊的欄位相同回 `accepted`。
4. `client_order_id` 是不透明的字串，不解碼。交易所放不下它（長度或字元）時，**必須**自己保存對照，讓重啟之後 recon 出來的單仍帶著原本的 `client_order_id`；做不到就拒絕這筆單（106）。
5. 先回 `accepted`，再送往交易所。送出時發 `SUBMITTED`（`PENDING_NEW`）。

**本地拒絕**用 §7.2 的 1xx，依序檢查：

| code | 什麼時候 |
|---|---|
| 106 | `client_order_id` 是空的；同一個 id 內容不同；商品不在 SYM 或不是 `TRADABLE`；沒有方向或類型；限價沒有價格；數量與 `quote_qty` 都沒有；對齊刻度之後不合商品的上下限 |
| 105 | 這個帳號不能交易這個商品 |
| 103 | `params` 帶了 `positionSide`、`posSide`、`positionIdx`。平台一個商品只有一個部位，不支援雙向持倉 |
| 102 | 帳號是 `DEGRADED`。只擋下單，撤單照常 |
| 108 | 自己的或交易所的限速。不排隊、不重試 |

價格依方向對齊 `price_tick`（買單往下、賣單往上），數量對齊 `qty_step`。單位照 E02-D003：數量是 `contract_value_ccy`，要送張數的交易所自己除以 `contract_size`。

**撤單：**

1. `Cancel` 以 `client_order_id` 指名。不認得、或已經終結，回 107；`UNKNOWN` 的可以撤。已經有撤單在途（`cancel_sent_ns` 不是 0）的，回 `accepted`，不再送。
2. `BatchCancel` 是一筆批次。清單是空的、或有一筆沒有 id，整筆 106；有一筆對不到活單，整筆 107。都什麼都不送。沒有批次撤單的交易所回 106，並在 `ViewReply.cancel_batch` 填 1，SDK 會改成逐筆撤。
3. 收下的每一張先發 `CANCEL_REQUESTED`，`cancel_sent_ns` 設成現在，`status` 不變。

### 14.6 結果不明

請求寫出去之後沒有得到讀得懂的回答（逾時、斷線、5xx），結果就是不明。

1. **不得重送，也不得換一條路再送一次。** 單可能已經在交易所上。
2. 下單：發 `OUTCOME_UNKNOWN`，`status` 是 `UNKNOWN`。撤單：不發事件，`status` 與 `cancel_sent_ns` 都不變。
3. 等到請求不可能再被交易所收下之後才查：送出時間加上請求的有效期與時鐘誤差。太早查到「沒有這張單」不算數。
4. 查到就發 `OrderUpdate`，`cause` 是 `RECONCILED`。確定沒有這張單，是 `REJECTED`，code 120。
5. 查詢失敗要一直重試。超過 5 分鐘仍沒有結論，帳號標成 `DEGRADED`，`reason` 是 `query_failed`；都有結論之後恢復。
6. 讀得懂的拒絕不是不明：下單是 `REJECTED`，撤單是 `CANCEL_REJECTED` 並清掉 `cancel_sent_ns`，`code` 是交易所的代碼。

### 14.7 C6：`td.view.{td_instance}.{api_id}`

從 `Init` 完成起就回答，只讀記憶體，不打交易所。

1. 每一則回覆都帶 `state`、`reconciled_at_ns`、`incarnation`、`seq`、`cancel_batch`。
2. `ReconRequest`：所有活單、持倉、餘額，三者與 `seq` **必須**是同一個時刻。`seq` 是這份快照已經涵蓋到的 `td.evt` 序號：策略拿快照之後，只套用序號更大的事件。
3. `LeverageRequest`：不知道就不設 `leverage`。

### 14.8 C6：`td.evt.{td_instance}.{api_id}`

1. `seq` 每個 incarnation 從 1 起，**必須**連續。`source` 是 `MFTIKO_WORKER_KEY` 與 `MFTIKO_INCARNATION`。
2. 一張單的每一次變化一則 `OrderUpdate`，`order` 是變化之後的**完整**狀態。`cause` 與 `status` 的對應見 §7.2。同一次變化只發一則：交易所的回答與私有事件都報了，發佈前去重。
3. **不倒退**：`filled_qty` 不變小，終態不復活，晚到的舊事件丟掉。
4. 成交先發 `Fill`，或先發 `OrderUpdate`，都可以；兩者都要發。`fill_id` 在同一個商品上不重複，同一筆成交只發一次。
5. `PositionUpdate`、`BalanceUpdate` 是絕對值，不是差額。`free`、`locked`、`prelock` 互不重疊。
6. 換算不出 UID 的商品丟掉，記 log。

### 14.9 斷線與 recon

1. 收不到私有事件時，**必須** `Report(DEGRADED)`：新單回 102，撤單照常。接回之後先 recon，再回到 `READY`。
2. recon 是向交易所重新讀整個帳號，發一則 `Recon`，內容同 `ReconRequest` 的回覆。`Start`、斷線重連都要跑，也可以隨時跑。
3. recon 期間到的事件先留著，快照取代狀態之後依序套用。
4. 自己記著、快照卻沒有的活單，**不得**直接當作撤銷：記成 `UNKNOWN`，再照 §14.6 查。
5. 重啟之後的第一次 recon，**必須**帶出上一個 incarnation 留下的活單與它們的 `client_order_id`。

### 14.10 conformance 測試

```
mftiko-conformance -plane td -symbol TICKER -tick T -qty Q -price P [-cross P] [-step S] [-contract-size C]
                   [-exch-ticker X] [-kind K] [-params JSON] [-credentials 檔案] [-rest-url U] [-stream-url U] [-simulated]
                   [-disrupt 指令] [-restore 指令] [-lose 指令] [-wait 30s] [-env K=V]... [-json 路徑] -- <worker argv>
```

黑箱測試（E24-D028、E24-D031），架構同 §13.9，回報格式與 exit code 同 §9.8。**它會真的下單**，請對著測試網或模擬器跑。正常結束時它自己的單都撤掉了；中途失敗可能留下單，要自己檢查。

- 每一筆都是買 `-qty`。`-price` 是掛得住、不會成交的價格，要在 `-tick` 的刻度上；`-cross` 是會立刻成交的價格，給了才測成交，跑完會留下 `-qty` 的部位。
- 商品的規格由這幾個旗標給，SYM 的替身照著回答：`-tick`、`-step`、`-contract-size`（預設 1，現貨不用），`-exch-ticker` 是交易所自己的寫法，預設是 `-symbol` 的最後一段。
- `-kind` 預設 `custom`；`-rest-url`、`-stream-url`、`-simulated` 對應 `InitPayload` 的同名欄位。`-credentials` 的格式同 §13.9。
- hook 是 shell 指令，`$WORKER_PID` 是 worker 的 pid。沒給就略過那一項，回報 `skip`，不算失敗：
  - `-disrupt` 讓 worker 收不到私有事件，`-restore` 接回。沒給 `-restore` 表示 worker 會自己接回，這時不檢查斷線期間的行為。
  - `-lose` 讓交易所不回答某一筆單，在下單**之前**執行，`$CLIENT_ORDER_ID` 是那筆單。交易所收不收下都可以。

| 檢查 | 內容 |
|---|---|
| `control` | `Hello` 的 `kind` 與 `contracts`；`Init` 之後答 `td.view`；`Start` 完成之前沒有 `td.order`；`READY` 的 `Report` 先於 `Done(START)` |
| `view` | `state`、`reconciled_at_ns`、`incarnation`、`cancel_batch`；`Start` 的 `Recon`；`LeverageRequest` |
| `submit` | 先 `SUBMITTED` 再 `ACCEPTED`；內容與送出的相同、有 `order_id`；`Report` 有 `first_submit_ns` |
| `align` | 不在刻度上的買價往下對齊 |
| `idempotent` | 同一個 id：內容相同回同樣的回覆，不同回 106，都不再送 |
| `reject` | 本地拒絕的 code；再送一次仍是同一個；不發 `td.evt` |
| `halt` | 商品暫停是 106，恢復之後那個 id 仍是 106，新的單正常 |
| `cancel` | `CANCEL_REQUESTED`、`CANCELLED`；已終結、不認得、空的 id |
| `batch_cancel` | 整筆收下或整筆拒絕；`cancel_batch` 是 1 時是 106 |
| `fill` | `FILLED`、`avg_price`；`Fill` 加起來等於數量；`PositionUpdate` 或 `BalanceUpdate`（要 `-cross`） |
| `unknown` | 沒有回答的單不重送，最後有結論（要 `-lose`） |
| `snapshot` | `ReconRequest` 的內容等於事件套到同一個 `seq` 的結果 |
| `reconnect` | 斷線時 `DEGRADED`、新單 102、撤單照收；接回之後 `Recon` 帶著原本的單，再回 `READY`（要 `-disrupt`） |
| `restart` | SIGKILL 之後，下一個 incarnation 有原本的單與 id，再送同一筆不會重複下單 |
| `events` | 全程的 `td.evt`：`seq` 連續、`source`、`cause` 與 `status` 相符、不倒退、終態不復活、不重複、沒有 NaN |
| `beat`、`permissions` | 同 §13.9 |
| `stop`、`sigterm`、`eof`、`bad_init` | 同 §13.9；`Stop` 之後單還在交易所上 |
| `secrets` | 每個 incarnation 的 stdout、stderr 都沒有憑證 |

它看不到交易所，所以有些規則沒辦法驗證，要自己測：請求真的只送了一次（它只看 `SUBMITTED` 幾次）、等請求不可能再被收下才查單、查單一直失敗時的 `query_failed`、賣單往上對齊、部分成交、限速。

內建的 worker（對 `exchangetest` 的假交易所）與 `examples/td/paper` 都通過同一套，CI 每次都跑。
