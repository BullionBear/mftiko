# 用 Python 寫的 MD worker

`worker.py` 只依 [PROTOCOL §13](../../../docs/PROTOCOL.md#13-md-worker-的實作契約草案e24) 寫成，沒有用到 mftiko 的程式庫，只用 `contract/proto` 產生的型別。它供應 `trade.*` 與 `orderbook_delta.*`，行情是合成的。要接真的來源，換掉 `Market` 就好；其他部分都是協議。

`params`（都可省略）：`{"base": 100, "interval_ms": 20}`。

以下指令都在 repo 根目錄執行。

## 跑起來

```sh
python3 -m venv .venv && .venv/bin/pip install -r examples/md/python/requirements-dev.txt
mkdir -p gen
.venv/bin/python -m grpc_tools.protoc -I contract/proto --python_out gen \
    contract/proto/mftiko/{common,worker,mdctl,md,sym}/v1/*.proto

go run ./cmd/mftiko-conformance -plane md -env PYTHONPATH=gen -disrupt 'kill -USR1 $WORKER_PID' \
    -- .venv/bin/python examples/md/python/worker.py
```

每一項都是 `pass`、exit 0 才算通過。`SIGUSR1` 是這個範例自己的約定：收到就當作與來源斷線再重連，讓 conformance 檢查得到 `reconnect`。你的 worker 用自己的方法斷線，例如 `-disrupt` 裡重啟你的假交易所。

## 打包

主機上沒有 Python（§13.2），直譯器與套件要一起放進 artifact。這裡用可以搬移位置的 [python-build-standalone](https://github.com/astral-sh/python-build-standalone)，由 `uv` 下載：

```sh
uv python install --install-dir py 3.13
mkdir worker && cp -r py/cpython-3.13.*-linux-x86_64-gnu worker/python
worker/python/bin/python3.13 -m pip install --break-system-packages -r examples/md/python/requirements.txt
rm -r worker/python/share worker/python/include      # terminfo 的 symlink 用到 ..，layer 不收；執行時也用不到
cp -r gen examples/md/python/worker.py worker/

go run ./cmd/mftiko-pack -kind md.conn -dir worker -entrypoint python/bin/python3.13,worker.py \
    -runtime python -env PYTHONPATH=gen -name pymd -repo registry:5000/desk/pymd -tag v1
```

印出來的 `sha256:…` 就是 digest。worker 以解開的目錄為工作目錄，所以 `worker.py` 與 `PYTHONPATH` 寫相對路徑。之後在 session 檔宣告它，見 [docs/cli.md「用自己的 MD」](../../../docs/cli.md#用自己的-md)。
