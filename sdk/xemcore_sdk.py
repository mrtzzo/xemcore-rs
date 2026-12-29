"""xemcore Python strategy SDK (protocol v1, JSON lines over stdin/stdout).

Subclass Strategy, override the callbacks you need and call run(MyStrategy) at the bottom of
strategy.py.  Anything you print() goes to the strategy log (stdout is reserved for the protocol).

Callbacks (all optional):
    on_init(ctx)  on_tick(ev)  on_trade(ev)  on_candle(ev)  on_mark_price(ev)  on_orderbook(ev)
    on_position_update(ev)  on_order_update(ev)  on_timer(ev)  on_shutdown()

Events are dicts with attribute access: ev.symbol, ev.price, ev.c, ev.closed, ...
Signals: ctx.long / short / close / partial_close / update_sl / update_tp / cancel_order / hold
"""
import json
import os
import select
import sys
import time
import traceback
from collections import deque

PROTOCOL = 1
_real_stdout = sys.stdout
sys.stdout = sys.stderr  # stray prints must never corrupt the protocol stream


class Ev(dict):
    """dict with attribute access; missing keys read as None."""
    def __getattr__(self, k):
        return self.get(k)


class _Reader:
    def __init__(self, fd=0):
        self.fd, self.buf, self.eof = fd, b"", False

    def readline(self, timeout):
        """Return a line (str), "" on timeout, None on EOF."""
        while b"\n" not in self.buf:
            if self.eof:
                return None
            r, _, _ = select.select([self.fd], [], [], timeout)
            if not r:
                return ""
            chunk = os.read(self.fd, 1 << 20)
            if not chunk:
                self.eof = True
                return None if not self.buf else self._pop_rest()
            self.buf += chunk
            timeout = 0  # drain what is available without waiting again
        line, self.buf = self.buf.split(b"\n", 1)
        return line.decode("utf-8", "replace")

    def _pop_rest(self):
        line, self.buf = self.buf, b""
        return line.decode("utf-8", "replace")


class Context:
    def __init__(self, init, io):
        self._io = io
        self.name = init.get("name")
        self.mode = init.get("mode")          # SIMULATED | DEMO | REAL | BACKTEST
        self.account = init.get("account")
        self.params = init.get("params") or {}
        self.subscriptions = init.get("subscriptions") or []
        self.capital = init.get("capital")
        self.sync = bool(init.get("sync"))    # True in backtests (lock-step)
        self._n = 0

    # ---- logging / ids ----
    def log(self, msg, level="info"):
        self._io.send({"t": "log", "level": level, "msg": str(msg)})

    def uid(self, prefix="s"):
        self._n += 1
        return "%s-%d-%d" % (prefix, int(time.time() * 1000), self._n)

    # ---- signals ----
    def signal(self, action, **kw):
        # Drop None kwargs: the core's Signal reader expects concrete types, and a null
        # `order_id` (from cancel_order(symbol=...) with the default order_id=None) used to
        # make the whole CANCEL_ORDER signal fail deserialization and be silently dropped.
        kw = {k: v for k, v in kw.items() if v is not None}
        kw["action"] = action
        self._io.send({"t": "signal", "signal": kw})

    def long(self, symbol, **kw):
        """kw: qty | notional | margin_usd | risk_pct (needs sl), sl, tp, leverage, order_type
        (MARKET|LIMIT|STOP|STOP_LIMIT|STOP_MARKET|TRAILING_STOP_MARKET), price, stop_price,
        activation_price, callback_rate, time_in_force (GTC|IOC|FOK|GTX), post_only, iceberg_qty,
        tp_ladder=[{price, fraction}], trail_pct, be_pct, margin_mode, reason, id"""
        self.signal("LONG", symbol=symbol, **kw)

    def short(self, symbol, **kw):
        self.signal("SHORT", symbol=symbol, **kw)

    def close(self, symbol, reason=None):
        self.signal("CLOSE", symbol=symbol, reason=reason or "strategy close")

    def partial_close(self, symbol, fraction, reason=None):
        self.signal("PARTIAL_CLOSE", symbol=symbol, fraction=fraction, reason=reason or "partial close")

    def update_sl(self, symbol, price, trail_pct=None, be_pct=None):
        kw = {"symbol": symbol, "sl": price}
        if trail_pct:
            kw["trail_pct"] = trail_pct
        if be_pct:
            kw["be_pct"] = be_pct
        self.signal("UPDATE_SL", **kw)

    def update_tp(self, symbol, price):
        self.signal("UPDATE_TP", symbol=symbol, tp=price)

    def cancel_order(self, order_id=None, symbol=None):
        self.signal("CANCEL_ORDER", order_id=order_id, symbol=symbol)

    def amend_order(self, order_id, price=None, qty=None, stop_price=None,
                    activation_price=None, callback_rate=None, time_in_force=None,
                    post_only=None):
        kw = {"order_id": order_id}
        if price is not None: kw["price"] = price
        if qty is not None: kw["qty"] = qty
        if stop_price is not None: kw["stop_price"] = stop_price
        if activation_price is not None: kw["activation_price"] = activation_price
        if callback_rate is not None: kw["callback_rate"] = callback_rate
        if time_in_force is not None: kw["time_in_force"] = time_in_force
        if post_only is not None: kw["post_only"] = bool(post_only)
        self.signal("AMEND_ORDER", **kw)

    def set_tp_ladder(self, symbol, levels):
        """Replace position TP ladder with reduce-only pending limits [{price, fraction}, ...]."""
        self.signal("SET_TP_LADDER", symbol=symbol, tp_ladder=levels)

    def batch(self, orders):
        """Submit multiple order signals sequentially (live uses per-order exchange calls)."""
        self.signal("BATCH", orders=list(orders))

    def hold(self):
        self.signal("HOLD")

    # ---- data (blocking requests to the core) ----
    def history(self, symbol, interval, limit=200):
        """Closed candles, oldest first: dicts with ts,o,h,l,c,v."""
        return [Ev(x) for x in (self._io.rpc("get_history", symbol=symbol, interval=interval, limit=limit) or [])]

    def account_state(self):
        return Ev(self._io.rpc("get_account") or {})

    def positions(self):
        return [Ev(x) for x in (self._io.rpc("get_positions") or [])]

    def position(self, symbol):
        for p in self.positions():
            if p.symbol == symbol:
                return p
        return None

    def orders(self):
        return [Ev(x) for x in (self._io.rpc("get_orders") or [])]

    def price(self, symbol):
        return Ev(self._io.rpc("get_price", symbol=symbol) or {})

    def symbol_info(self, symbol):
        return Ev(self._io.rpc("symbol_info", symbol=symbol) or {})

    # ---- persistent custom state (stored by the core, survives restarts/reloads) ----
    def load_state(self):
        raw = self._io.rpc("get_state")
        try:
            return json.loads(raw) if raw else {}
        except Exception:
            return {}

    def save_state(self, state):
        self._io.rpc("set_state", value=json.dumps(state))


class Strategy:
    def on_init(self, ctx): pass
    def on_tick(self, ev): pass
    def on_trade(self, ev): pass
    def on_candle(self, ev): pass
    def on_mark_price(self, ev): pass
    def on_orderbook(self, ev): pass
    def on_position_update(self, ev): pass
    def on_order_update(self, ev): pass
    def on_timer(self, ev): pass
    def on_shutdown(self): pass


_DISPATCH = {
    "tick": "on_tick", "trade": "on_trade", "candle": "on_candle", "mark_price": "on_mark_price",
    "orderbook": "on_orderbook", "position_update": "on_position_update", "order_update": "on_order_update",
    "timer": "on_timer",
    # liquidation / open_interest / funding events are delivered to on_event if defined
}


class _IO:
    def __init__(self):
        self.reader = _Reader()
        self.pending = deque()
        self.rid = 0
        self.shutdown = False

    def send(self, obj):
        obj["v"] = PROTOCOL
        _real_stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
        _real_stdout.flush()

    def rpc(self, method, **args):
        self.rid += 1
        rid = self.rid
        self.send({"t": "rpc", "id": rid, "method": method, "args": args})
        while True:
            line = self.reader.readline(30)
            if line is None:
                self.shutdown = True
                raise RuntimeError("core closed the connection during rpc")
            if line == "":
                raise TimeoutError("rpc %s timed out" % method)
            try:
                m = json.loads(line)
            except ValueError:
                continue
            if m.get("t") == "rpc_result" and m.get("id") == rid:
                if m.get("error"):
                    raise RuntimeError(m["error"])
                return m.get("result")
            self.pending.append(m)  # an event arrived while waiting; handle it afterwards


def run(strategy):
    """Run a Strategy class (or instance) until the core asks it to stop."""
    io = _IO()
    first = io.reader.readline(30)
    if not first:
        return
    init = json.loads(first)
    if init.get("t") != "init" or init.get("v") != PROTOCOL:
        sys.stderr.write("unsupported protocol handshake: %r\n" % (init,))
        sys.exit(2)
    ctx = Context(init, io)
    st = strategy() if isinstance(strategy, type) else strategy
    st.ctx = ctx
    try:
        st.on_init(ctx)
    except Exception:
        traceback.print_exc()
        ctx.log("on_init failed:\n" + traceback.format_exc(), "error")
        sys.exit(3)
    io.send({"t": "ready"})
    last_hb, last_seq = 0.0, 0

    def handle(m):
        nonlocal last_hb, last_seq
        t = m.get("t")
        if t == "shutdown":
            io.shutdown = True
            return
        if t != "event":
            return
        ev = Ev(m["event"])
        seq = m.get("seq", 0)
        name = _DISPATCH.get(ev.get("type")) or "on_event"
        fn = getattr(st, name, None)
        if fn is not None:
            try:
                fn(ev)
            except Exception:
                tb = traceback.format_exc()
                sys.stderr.write(tb)
                ctx.log("callback %s raised:\n%s" % (name, tb), "error")
        last_seq = seq
        if ctx.sync:
            io.send({"t": "done", "seq": seq})
        elif time.time() - last_hb > 0.5:
            io.send({"t": "hb", "seq": seq})
            last_hb = time.time()

    while not io.shutdown:
        if io.pending:
            handle(io.pending.popleft())
            continue
        line = io.reader.readline(0.5)
        if line is None:
            break
        if line == "":
            io.send({"t": "hb", "seq": last_seq})  # idle heartbeat
            last_hb = time.time()
            continue
        try:
            handle(json.loads(line))
        except ValueError:
            continue
    try:
        st.on_shutdown()
    except Exception:
        traceback.print_exc()
