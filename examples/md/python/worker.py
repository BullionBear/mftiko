#!/usr/bin/env python3
"""An MD worker written from PROTOCOL §13 alone: no mftiko library, only the generated protobuf code.

It serves trade.* and orderbook_delta.* from a synthetic market. To serve a real venue, replace Market: everything
else is the protocol. Run it under the conformance suite before a strategy does (see README.md).

  C4   fd 3: length-prefixed protobuf with the shim (PROTOCOL §5)
  C5   mdctl.v1: the feed list down, each feed's state up (§13.4)
  C6   NATS: events on {feed_prefix}, answers on {view_prefix}, SYM for the UID (§13.5–§13.7)
"""
import asyncio
import functools
import json
import os
import random
import signal
import socket
import struct
import sys
import threading
import time
from collections import deque

import nats
import xxhash

from mftiko.common.v1 import common_pb2 as common
from mftiko.md.v1 import md_pb2 as md
from mftiko.md.v1 import read_pb2 as read
from mftiko.mdctl.v1 import mdctl_pb2 as mdctl
from mftiko.sym.v1 import sym_pb2 as sym
from mftiko.worker.v1 import worker_pb2 as c4

MDCTL = "mdctl.v1"
TAPE_MAX, PAGE_DEFAULT, PAGE_MAX = 20000, 1000, 5000


def log(level, message, **fields):  # §9.1: one JSON object a line, and never a credential
    print(json.dumps({"level": level, "message": message, **fields}), file=sys.stderr, flush=True)


class Shim:
    """The worker's end of fd 3. Beat has a thread of its own, so nothing the event loop does can hold it up."""

    def __init__(self):
        self.sock = socket.socket(fileno=int(os.environ.get("MFTIKO_CTL_FD", "3")))
        self.sock.set_inheritable(False)
        self.lock = threading.Lock()
        self.send(hello=c4.Hello(kind="conn", release="pymd", contracts=["worker.v1", MDCTL, "md.v1"], pid=os.getpid()))
        threading.Thread(target=self._beat, daemon=True).start()

    def send(self, **message):
        body = c4.WorkerUp(**message).SerializeToString()
        with self.lock:
            self.sock.sendall(struct.pack(">I", len(body)) + body)

    def _beat(self):
        n = 0
        while True:
            time.sleep(1)
            n += 1
            try:
                self.send(beat=c4.Beat(seq=n))
            except OSError:
                return

    async def messages(self):
        reader, _ = await asyncio.open_connection(sock=self.sock.dup())
        try:
            while True:
                size, = struct.unpack(">I", await reader.readexactly(4))
                yield c4.WorkerDown.FromString(await reader.readexactly(size))
        except (asyncio.IncompleteReadError, ConnectionError):
            return  # the shim is gone


class Market:
    """A synthetic venue connection. reconnect() is what a dropped websocket does to a real one."""

    def __init__(self, params):
        self.base = float(params.get("base", 100))
        self.every = float(params.get("interval_ms", 20)) / 1000
        self.books = {}
        self.trade_id = 0

    def snapshot(self, ticker):
        self.books[ticker] = {
            "bids": {round(self.base - 0.01 * i, 2): 1.0 + i for i in range(1, 11)},
            "asks": {round(self.base + 0.01 * i, 2): 1.0 + i for i in range(1, 11)},
        }
        return self.books[ticker]

    def trade(self):
        self.trade_id += 1
        return str(self.trade_id), round(self.base + random.randint(-5, 5) * 0.01, 2), random.randint(1, 9) / 10

    def diff(self, ticker):
        side = random.choice(("bids", "asks"))
        book = self.books[ticker][side]
        step = -0.01 if side == "bids" else 0.01
        price = round(self.base + step * random.randint(1, 12), 2)
        qty = 0.0 if price in book and len(book) > 3 and random.random() < 0.4 else random.randint(1, 50) / 10
        if qty:
            book[price] = qty
        else:
            del book[price]
        return side, price, qty


class Feed:
    def __init__(self, name):
        self.name = name
        self.topic, self.ticker = name.split(".", 1)
        self.uid, self.state, self.reason, self.sub = 0, mdctl.FEED_STATE_PENDING, "connecting", None
        self.needs_reset = True

    @property
    def live(self):
        return self.state == mdctl.FEED_STATE_SUBSCRIBED


class Worker:
    topics = ("trade", "orderbook_delta")

    def __init__(self):
        self.shim = Shim()
        self.feeds, self.seq, self.tape, self.gaps = {}, {}, {}, {}
        self.epoch, self.connected, self.version = 0, False, None
        self.nc, self.lock, self.down_at = None, asyncio.Lock(), 0

    # ---- C4 ----

    async def run(self):
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        loop.add_signal_handler(signal.SIGTERM, stop.set)
        loop.add_signal_handler(signal.SIGUSR1, lambda: asyncio.ensure_future(self.drop()))  # the example's own: see README
        work = asyncio.ensure_future(self.serve())
        ended = asyncio.ensure_future(stop.wait())
        await asyncio.wait({work, ended}, return_when=asyncio.FIRST_COMPLETED)
        if work.done() and work.result() is not None:
            return work.result()
        return self.finish("stop")

    async def serve(self):
        """Returns an exit code, or None for an ordinary end."""
        async for m in self.shim.messages():
            kind = m.WhichOneof("msg")
            if kind == "init":
                try:
                    await self.init(mdctl.InitPayload.FromString(m.init.payload))
                except Exception as e:  # noqa: BLE001 - the reason must not carry a credential, so only its type
                    self.shim.send(done=c4.Done(verb=c4.VERB_INIT, ok=False, error=type(e).__name__))
                    self.shim.send(exiting=c4.Exiting(outcome=common.OUTCOME_INIT_FAILED, reason=type(e).__name__))
                    self.shim.send(stopped=c4.Stopped(on_stop_completed=False))
                    return 10
                self.shim.send(done=c4.Done(verb=c4.VERB_INIT, ok=True))
            elif kind == "start":
                self.shim.send(done=c4.Done(verb=c4.VERB_START, ok=True))
                self.shim.send(stage=c4.Stage(name="running"))
                self.tasks = [asyncio.ensure_future(t) for t in (self.connect(), self.publish(), self.reconcile())]
            elif kind == "live":
                want = mdctl.Desired.FromString(m.live.payload)
                await self.desired([f for a in want.atoms for f in a.feeds], want.version)
                self.shim.send(applied=c4.Applied(digest=m.live.digest))
            elif kind == "stop":
                return None
        return 0  # EOF: nobody is left to report to

    def finish(self, reason):
        self.shim.send(exiting=c4.Exiting(outcome=common.OUTCOME_DONE, reason=reason))
        self.shim.send(stopped=c4.Stopped(on_stop_completed=True))
        return 0

    async def init(self, p):
        if not p.feed_prefix or not p.HasField("nats"):
            raise ValueError
        self.market = Market(json.loads(p.params or b"{}"))
        self.epoch, self.feed_prefix, self.view_prefix = p.conn_epoch, p.feed_prefix, p.view_prefix
        creds = f"-----BEGIN NATS USER JWT-----\n{p.nats.user_jwt}\n------END NATS USER JWT------\n\n" \
                f"-----BEGIN USER NKEY SEED-----\n{p.nats.seed}\n------END USER NKEY SEED------\n"
        self.nc = await nats.connect(
            os.environ["MFTIKO_NATS_URL"], user_credentials=nats.aio.client.RawCredentials(creds),
            inbox_prefix=p.nats.inbox_prefix.encode(), max_reconnect_attempts=-1)

    # ---- the venue connection: its number is reported before anything is published with it (§13.4) ----

    async def connect(self):
        self.epoch += 1
        self.report()
        await asyncio.sleep(0.05)  # a real worker dials here
        for f in self.feeds.values():
            f.needs_reset = True
        if self.down_at:
            now = time.time_ns()
            for name, tape in self.tape.items():
                if tape:
                    last = tape[-1]
                    self.gaps.setdefault(name, []).append(read.Gap(
                        start_ns=self.down_at, end_ns=now, last=read.Cursor(conn_epoch=last.conn_epoch, seq=last.seq)))
        self.seq.clear()
        self.connected = True
        await self.refresh()

    async def drop(self):
        self.connected, self.down_at = False, time.time_ns()
        for f in self.feeds.values():
            if f.live:
                f.state, f.reason = mdctl.FEED_STATE_PENDING, "reconnecting"
        await self.connect()

    # ---- mdctl.v1 ----

    def report(self):
        r = mdctl.Report(conn_epoch=self.epoch, bus_up=self.nc.is_connected,
                         state=mdctl.CONN_STATE_LIVE if self.connected else mdctl.CONN_STATE_CONNECTING)
        if self.version is not None:
            r.applied.CopyFrom(self.version)
        for f in self.feeds.values():
            r.feeds.add(feed=f.name, state=f.state, reason="" if f.live else f.reason)
        self.shim.send(report=c4.Report(contract=MDCTL, payload=r.SerializeToString()))

    async def desired(self, names, version):
        async with self.lock:
            self.version = version
            await self._replace(names)
            await self._refresh()

    async def _replace(self, names):
        for name in [n for n in self.feeds if n not in names]:
            f = self.feeds.pop(name)
            if f.sub:
                await f.sub.unsubscribe()
            self.tape.pop(name, None)
            self.gaps.pop(name, None)
        for name in names:
            if name not in self.feeds:
                self.feeds[name] = Feed(name)

    async def refresh(self):
        async with self.lock:
            await self._refresh()

    async def _refresh(self):
        """Works out every feed's state from SYM and the connection, then reports all of them."""
        for f in list(self.feeds.values()):
            await self.resolve(f)
            if f.live and not f.sub:
                f.sub = await self.nc.subscribe(f"{self.view_prefix}.{f.name}", cb=functools.partial(self.view, f))
        self.report()

    async def resolve(self, f):
        if f.topic not in self.topics:
            f.state, f.reason = mdctl.FEED_STATE_REJECTED, "unsupported"
            return
        ask = sym.Request(get=sym.GetRequest(universal_ticker=f.ticker)).SerializeToString()
        try:
            reply = await self.nc.request("sym", ask, timeout=3)
        except Exception:  # noqa: BLE001 - SYM is away: that passes, so the feed waits (§13.5)
            f.state, f.reason = mdctl.FEED_STATE_PENDING, "sym unavailable"
            return
        try:
            info = sym.Reply.FromString(reply.data).info
        except Exception:  # noqa: BLE001 - an error reply is not a sym.Reply
            info = sym.SymbolInfo()
        if not info.uid:
            f.state, f.reason = mdctl.FEED_STATE_REJECTED, "not listed"
        elif info.status != sym.SYMBOL_STATUS_TRADABLE:
            f.state, f.reason = mdctl.FEED_STATE_PENDING, sym.SymbolStatus.Name(info.status)
        elif not self.connected:
            f.uid, f.state, f.reason = info.uid, mdctl.FEED_STATE_PENDING, "connecting"
        else:
            if not f.live:
                f.needs_reset = True
            f.uid, f.state, f.reason = info.uid, mdctl.FEED_STATE_SUBSCRIBED, ""

    async def reconcile(self):
        """SYM's notices, and a look now and then in case one was lost."""
        kick = asyncio.Event()

        async def changed(_):
            kick.set()

        await self.nc.subscribe("sym.v1.changed.>", cb=changed)
        while True:
            try:
                await asyncio.wait_for(kick.wait(), 30)
            except asyncio.TimeoutError:
                pass
            kick.clear()
            await self.refresh()

    # ---- md.v1 ----

    async def emit(self, f, event):
        event.uid = f.uid
        now, seq = time.time_ns(), self.seq.get(f.name, 0) + 1
        self.seq[f.name] = seq
        payload = event.SerializeToString()
        if f.topic == "trade":
            self.tape.setdefault(f.name, deque(maxlen=TAPE_MAX)).append(
                read.TapeEvent(conn_epoch=self.epoch, seq=seq, md_ts_ns=now, event=event))
        # §7.1: version, 7 reserved bytes, md_ts_ns, conn_epoch, seq, digest; little-endian
        envelope = struct.pack("<B7xqQQQ", 1, now, self.epoch, seq, xxhash.xxh64_intdigest(payload))
        await self.nc.publish(f"{self.feed_prefix}.{f.name}", envelope + payload)

    async def publish(self):
        while True:
            await asyncio.sleep(self.market.every)
            if not self.connected:
                continue
            meta = md.Meta(exch_ts_ns=time.time_ns())
            for f in list(self.feeds.values()):
                if not f.live:
                    continue
                if f.topic == "trade":
                    trade_id, price, qty = self.market.trade()
                    await self.emit(f, md.FeedEvent(trade=md.Trade(
                        meta=meta, trade_id=trade_id, price=price, qty=qty, side=common.SIDE_BUY)))
                    continue
                delta = md.OrderBookDelta(meta=meta)
                if f.needs_reset:  # §13.7: the first of a connection, and after every resync, is the whole book
                    f.needs_reset, delta.reset = False, True
                    for side, levels in self.market.snapshot(f.ticker).items():
                        for price, qty in levels.items():
                            getattr(delta, side).add(price=price, qty=qty)
                else:
                    side, price, qty = self.market.diff(f.ticker)
                    getattr(delta, side).add(price=price, qty=qty)
                await self.emit(f, md.FeedEvent(order_book_delta=delta))

    # ---- md.view (§13.6) ----

    async def view(self, f, m):
        try:
            q = read.ViewRequest.FromString(m.data)
        except Exception:  # noqa: BLE001
            return await m.respond(read.ViewReply(error="invalid").SerializeToString())
        reply = self.tape_page(f, q) if f.topic == "trade" else self.book(f)
        await m.respond(reply.SerializeToString())

    def book(self, f):
        if f.needs_reset or f.ticker not in self.market.books or not self.seq.get(f.name):
            return read.ViewReply(error="not_synced")
        b = self.market.books[f.ticker]
        return read.ViewReply(book=read.BookSnapshot(
            bids=[md.Level(price=p, qty=q) for p, q in sorted(b["bids"].items(), reverse=True)],
            asks=[md.Level(price=p, qty=q) for p, q in sorted(b["asks"].items())],
            conn_epoch=self.epoch, seq=self.seq[f.name], md_ts_ns=time.time_ns(), uid=f.uid))

    def tape_page(self, f, q):
        if q.limit > PAGE_MAX:
            return read.ViewReply(error="invalid")
        limit = q.limit or PAGE_DEFAULT
        tape, gaps = self.tape.get(f.name, ()), self.gaps.get(f.name, [])
        page, more = [], False
        for e in reversed(tape):
            if q.HasField("before") and (e.conn_epoch, e.seq) >= (q.before.conn_epoch, q.before.seq):
                continue
            if q.HasField("since_ns") and e.md_ts_ns < q.since_ns:
                break
            if len(page) == limit:
                more = True
                break
            page.append(e)
        t = read.TapePage(events=page, more=more, head=read.Cursor(conn_epoch=self.epoch, seq=self.seq.get(f.name, 0)))
        if more:
            t.next.CopyFrom(read.Cursor(conn_epoch=page[-1].conn_epoch, seq=page[-1].seq))
        if tape:
            t.continuous_since_ns = max(tape[0].md_ts_ns, gaps[-1].end_ns if gaps else 0)
        if page:
            t.gaps.extend(g for g in gaps if g.end_ns >= page[-1].md_ts_ns)
        return read.ViewReply(tape=t)


async def main():
    worker = Worker()
    code = await worker.run()
    if worker.nc and worker.nc.is_connected:
        await worker.nc.flush()
    os._exit(code)  # the Beat thread must not keep the process up


if __name__ == "__main__":
    asyncio.run(main())
