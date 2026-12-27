#!/usr/bin/env python3
"""
lora_tunnel_dual.py - full duplex TCP <-> LoRa tunnel using TWO serial ports per machine:
one port only for SENDING and another port only for RECEIVING (two LoRa modules / two channels).

    machine A:  python3 lora_tunnel_dual.py --tx-port /dev/ttyUSB0 --rx-port /dev/ttyUSB1 --listen 2222
    machine B:  python3 lora_tunnel_dual.py --tx-port COM5 --rx-port COM6 --connect 127.0.0.1:22

Radio wiring: the module on A's --tx-port must reach the module on B's --rx-port (channel X) and the module on
B's --tx-port must reach the module on A's --rx-port (channel Y). Nothing is ever written to the RX port and
nothing is ever read from the TX port. Both ports use the same baud rate (--baud). The transmit cap
(--max-bps) applies to the TX port.

Wire protocol (same framing as the Android file-transfer app, big endian):

    0xAA 0x55 | type | conn id | seq (u16) | len | payload (0..len) | CRC16-CCITT (type..payload)

    type bit 7 = "sent by the side that initiated the connection", bits 0-6:
      1 OPEN      initiator -> acceptor   payload: service id (u8)         (retried until OPEN_ACK)
      2 OPEN_ACK  acceptor  -> initiator  connection to the target is up
      3 DATA      sequenced, payload = stream bytes
      5 ACK       seq = first missing sequence number, payload = u32 bitmap (bit i: base+1+i received)
      6 FIN       sequenced, "no more data in this direction" (TCP half close)
      7 RST       abort connection

Both directions of every connection have their own sliding window (selective repeat), ACKs travel on the
opposite radio channel, so data flows in both directions at the same time (full duplex). All frames leaving a
node go through one rate limiter: a frame of N bytes occupies N*bits_per_byte/max_bps seconds.
No authentication or encryption is done on the radio link.
"""
import argparse
import asyncio
import binascii
import collections
import logging
import queue
import random
import struct
import sys
import threading
import time

log = logging.getLogger("lora_tunnel_dual")

MAGIC = b"\xAA\x55"
HEADER_LEN = 7
CRC_LEN = 2
OVERHEAD = HEADER_LEN + CRC_LEN
T_OPEN, T_OPEN_ACK, T_DATA, T_ACK, T_FIN, T_RST = 1, 2, 3, 5, 6, 7
FLAG_INIT = 0x80


def crc16(data):
    """CRC16-CCITT (poly 0x1021, init 0xFFFF) - identical to the Android app."""
    return binascii.crc_hqx(data, 0xFFFF)


def encode_frame(ftype, session, seq, payload=b""):
    body = struct.pack(">BBHB", ftype, session, seq & 0xFFFF, len(payload)) + payload
    return MAGIC + body + struct.pack(">H", crc16(body))


class FrameParser:
    """Rebuilds frames from the raw serial byte stream, drops damaged frames and re-synchronises."""

    def __init__(self):
        self.buf = bytearray()
        self.good = 0
        self.bad = 0

    def feed(self, data):
        buf = self.buf
        buf += data
        out = []
        while True:
            i = buf.find(MAGIC)
            if i < 0:
                if buf and buf[-1] == MAGIC[0]:
                    del buf[:-1]
                else:
                    buf.clear()
                break
            if i > 0:
                del buf[:i]
            if len(buf) < HEADER_LEN:
                break
            plen = buf[6]
            total = HEADER_LEN + plen + CRC_LEN
            if len(buf) < total:
                break
            if crc16(bytes(buf[2:HEADER_LEN + plen])) != ((buf[total - 2] << 8) | buf[total - 1]):
                self.bad += 1
                del buf[:1]
                continue
            out.append((buf[2], buf[3], (buf[4] << 8) | buf[5], bytes(buf[HEADER_LEN:HEADER_LEN + plen])))
            self.good += 1
            del buf[:total]
        if len(buf) > 4096:
            buf.clear()
        return out


class Config:
    def __init__(self, **kw):
        self.baud = 9600
        self.max_bps = 4000          # throughput cap of everything this node transmits
        self.bits_per_byte = 10      # 10 = 8 data + start + stop bit (cap applies to the line rate)
        self.guard_ms = 20           # idle gap between frames
        self.frame_size = 240        # max bytes of one frame on the wire
        self.window = 16             # max unacknowledged frames per direction (1..32)
        self.ack_delay = 0.4         # s, delayed ACK
        self.ack_every = 4           # ACK at the latest after this many new frames
        self.rto = 0.0               # initial retransmit timeout in s (0 = derive from speed)
        self.rto_min = 0.0
        self.rto_max = 60.0
        self.max_retries = 12
        self.open_tries = 8
        self.linger = 30.0
        self.connect_timeout = 10.0
        self.max_conns = 16
        for k, v in kw.items():
            if not hasattr(self, k):
                raise TypeError("unknown option " + k)
            setattr(self, k, v)
        if not 1 <= self.window <= 32:
            raise ValueError("window must be 1..32")
        if not OVERHEAD + 1 <= self.frame_size <= OVERHEAD + 255:
            raise ValueError("frame size must be %d..%d" % (OVERHEAD + 1, OVERHEAD + 255))
        self.frame_time = self.frame_size * self.bits_per_byte / float(self.max_bps)
        if self.rto <= 0:
            self.rto = (self.ack_every + 2) * self.frame_time + 2 * self.ack_delay
        if self.rto_min <= 0:
            self.rto_min = 2 * self.frame_time + self.ack_delay
        self.rto = min(max(self.rto, self.rto_min), self.rto_max)


class Item:
    """One sequenced unit (DATA or FIN) waiting to be acknowledged."""
    __slots__ = ("seq", "ftype", "payload", "sent_at", "first_sent", "next_at", "tries", "sacked", "lost")

    def __init__(self, seq, ftype, payload):
        self.seq = seq
        self.ftype = ftype
        self.payload = payload
        self.sent_at = None
        self.first_sent = None
        self.next_at = 0.0
        self.tries = 0
        self.sacked = False
        self.lost = False


class Conn:
    def __init__(self, tun, cid, local_init, service):
        self.t = tun
        self.cid = cid
        self.local_init = local_init
        self.service = service
        self.state = "opening" if local_init else "connecting"   # -> open -> closed
        self.reader = None
        self.writer = None
        self.task = None
        # transmit direction
        self.send_base = 0
        self.send_next = 0
        self.unacked = collections.OrderedDict()
        self.fin_seq = None
        self.fin_acked = False
        self.window_evt = asyncio.Event()
        # receive direction
        self.expected = 0
        self.rxbuf = {}
        self.peer_fin = False
        self.ack_due = None
        self.rx_since_ack = 0
        # open handshake / lifetime
        self.open_tries = 0
        self.open_next = 0.0
        self.linger_until = None

    @property
    def key(self):
        return (self.cid, self.local_init)

    def wire_type(self, ftype):
        return ftype | (FLAG_INIT if self.local_init else 0)

    def label(self):
        return "conn %d%s" % (self.cid, "/L" if self.local_init else "/R")

    # ---- lifecycle ---------------------------------------------------------------------------
    def establish(self):
        if self.state == "open":
            return
        self.state = "open"
        log.info("%s established", self.label())
        self.task = asyncio.ensure_future(self.pump())
        self.t.kick.set()

    def abort(self, send_rst, why=""):
        if self.state == "closed":
            return
        was = self.state
        self.state = "closed"
        log.info("%s closed%s", self.label(), (" (" + why + ")") if why else "")
        if send_rst and was != "opening":
            self.t.ctrl.append(encode_frame(self.wire_type(T_RST), self.cid, 0))
        self.unacked.clear()
        self.window_evt.set()
        if self.writer is not None:
            try:
                self.writer.transport.abort()
            except Exception:
                pass
        if self.task is not None and self.task is not asyncio.current_task():
            self.task.cancel()
        self.t.conns.pop(self.key, None)
        self.t.kick.set()

    def check_done(self):
        if self.fin_acked and self.peer_fin and self.linger_until is None:
            self.linger_until = time.monotonic() + self.t.cfg.linger
            log.info("%s finished", self.label())
            if self.writer is not None:
                try:
                    self.writer.close()
                except Exception:
                    pass
            self.t.kick.set()

    # ---- TCP -> radio -----------------------------------------------------------------------
    def window_free(self):
        return self.send_next - self.send_base < self.t.cfg.window

    def queue_item(self, ftype, payload=b""):
        item = Item(self.send_next, ftype, payload)
        if ftype == T_FIN:
            self.fin_seq = item.seq
        self.unacked[item.seq] = item
        self.send_next += 1
        self.t.kick.set()

    async def pump(self):
        try:
            while True:
                while not self.window_free():
                    self.window_evt.clear()
                    await self.window_evt.wait()
                    if self.state == "closed":
                        return
                data = await self.reader.read(self.t.max_payload)
                if self.state == "closed":
                    return
                if not data:
                    self.queue_item(T_FIN)
                    return
                self.queue_item(T_DATA, data)
        except asyncio.CancelledError:
            raise
        except (OSError, ConnectionError) as e:
            self.abort(True, "tcp error: %s" % e)

    # ---- scheduler hooks --------------------------------------------------------------------
    def pending_ctrl(self, now):
        cfg = self.t.cfg
        if self.state == "opening":
            if now >= self.open_next:
                if self.open_tries >= cfg.open_tries:
                    self.abort(False, "no answer to OPEN")
                    return None
                self.open_tries += 1
                self.open_next = now + self.t.rto * 2 * random.uniform(1.0, 1.25)
                return encode_frame(self.wire_type(T_OPEN), self.cid, 0, bytes([self.service]))
            return None
        if self.state == "open" and self.ack_due is not None and now >= self.ack_due:
            self.ack_due = None
            self.rx_since_ack = 0
            bitmap = 0
            for i in range(32):
                if (self.expected + 1 + i) in self.rxbuf:
                    bitmap |= 1 << i
            self.t.stats["ack_tx"] += 1
            return encode_frame(self.wire_type(T_ACK), self.cid, self.expected, struct.pack(">I", bitmap))
        return None

    def next_data_frame(self, now):
        if self.state != "open":
            return None
        cfg = self.t.cfg
        for item in self.unacked.values():
            if item.sacked:
                continue
            if item.sent_at is None or item.lost or now >= item.next_at:
                if item.tries >= cfg.max_retries:
                    self.abort(True, "too many retransmissions")
                    return None
                if item.tries:
                    self.t.stats["retx"] += 1
                item.tries += 1
                item.lost = False
                item.sent_at = now
                if item.first_sent is None:
                    item.first_sent = now
                backoff = 1.5 ** min(item.tries - 1, 4)
                item.next_at = now + self.t.rto * backoff * random.uniform(1.0, 1.25)
                return encode_frame(self.wire_type(item.ftype), self.cid, item.seq, item.payload)
        return None

    def next_deadline(self):
        d = None
        if self.state == "opening":
            d = self.open_next
        if self.state == "open":
            if self.ack_due is not None:
                d = self.ack_due if d is None else min(d, self.ack_due)
            for item in self.unacked.values():
                if not item.sacked and item.sent_at is not None:
                    d = item.next_at if d is None else min(d, item.next_at)
        if self.linger_until is not None:
            d = self.linger_until if d is None else min(d, self.linger_until)
        return d

    # ---- radio -> TCP -----------------------------------------------------------------------
    def schedule_ack(self, urgent):
        now = time.monotonic()
        due = now + (self.t.cfg.ack_delay * 0.5 if urgent else self.t.cfg.ack_delay)
        if self.rx_since_ack >= self.t.cfg.ack_every:
            due = now
        if self.ack_due is None or due < self.ack_due:
            self.ack_due = due
        self.t.kick.set()

    def rx_item(self, wseq, ftype, payload):
        delta = (wseq - (self.expected & 0xFFFF)) & 0xFFFF
        if delta >= 0x8000:
            delta -= 0x10000
        if delta < 0:                      # duplicate, our ACK probably got lost
            self.schedule_ack(True)
            return
        if delta > 32:
            return
        self.rxbuf[self.expected + delta] = (ftype, payload)
        progressed = False
        while self.expected in self.rxbuf:
            ft, pl = self.rxbuf.pop(self.expected)
            self.expected += 1
            self.rx_since_ack += 1
            progressed = True
            self.deliver(ft, pl)
            if self.state == "closed":
                return
        self.schedule_ack(urgent=delta > 0 or not progressed)

    def deliver(self, ftype, payload):
        w = self.writer
        if w is None:
            return
        if w.transport.is_closing() and not self.peer_fin:
            self.abort(True, "local TCP peer went away")
            return
        try:
            if ftype == T_DATA:
                w.write(payload)
                self.t.stats["bytes_rx"] += len(payload)
            elif ftype == T_FIN:
                self.peer_fin = True
                if w.can_write_eof():
                    w.write_eof()
                self.check_done()
        except Exception as e:
            self.abort(True, "tcp write error: %s" % e)

    def on_ack(self, wseq, payload):
        delta = (wseq - (self.send_base & 0xFFFF)) & 0xFFFF
        if delta > 0x8000:
            return
        new_base = self.send_base + delta
        if new_base > self.send_next:
            return
        now = time.monotonic()
        bitmap = struct.unpack(">I", payload[:4])[0] if len(payload) >= 4 else 0
        progressed = False
        while self.send_base < new_base:
            item = self.unacked.pop(self.send_base)
            self.send_base += 1
            progressed = True
            # RTT only from frames that were sent once and not already measured through the SACK bitmap
            # (frames stuck behind a lost one would otherwise inflate the estimate)
            if item.tries == 1 and not item.sacked and item.first_sent is not None:
                self.t.rtt_sample(now - item.first_sent)
            if item.ftype == T_FIN:
                self.fin_acked = True
        max_sacked = -1
        for i in range(32):
            if bitmap >> i & 1:
                it = self.unacked.get(new_base + 1 + i)
                if it is not None:
                    if not it.sacked and it.tries == 1 and it.first_sent is not None:
                        self.t.rtt_sample(now - it.first_sent)
                    it.sacked = True
                    max_sacked = new_base + 1 + i
        if max_sacked >= 0:                # something after a gap arrived -> the gap was lost
            for s, it in self.unacked.items():
                if s < max_sacked and not it.sacked and it.sent_at is not None \
                        and now - it.sent_at >= self.t.rto * 0.5:
                    it.lost = True
        if progressed:
            self.window_evt.set()
            self.check_done()
        self.t.kick.set()


class Tunnel:
    def __init__(self, cfg, write_fn, services):
        self.cfg = cfg
        self.write = write_fn            # write(bytes), must not block
        self.services = services         # service id -> (host, port)
        self.max_payload = cfg.frame_size - OVERHEAD
        self.conns = {}
        self.ctrl = collections.deque()
        self.kick = asyncio.Event()
        self.next_free = 0.0
        self.rr = 0
        self.parser = FrameParser()
        self.srtt = None
        self.rttvar = 0.0
        self.rto = cfg.rto
        self.last_id = 0
        self.tasks = []
        self.stats = collections.Counter()
        self.bytes_tx = 0

    # ---- helpers ----------------------------------------------------------------------------
    def rtt_sample(self, r):
        if self.srtt is None:
            self.srtt, self.rttvar = r, r / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - r)
            self.srtt = 0.875 * self.srtt + 0.125 * r
        self.rto = min(max(self.srtt + 4 * self.rttvar, self.cfg.rto_min), self.cfg.rto_max)

    def alloc_id(self):
        for _ in range(255):
            self.last_id = self.last_id % 255 + 1
            if (self.last_id, True) not in self.conns:
                return self.last_id
        return None

    # ---- local TCP clients (initiator side) ---------------------------------------------------
    def make_client_handler(self, service):
        def handle(reader, writer):
            if len(self.conns) >= self.cfg.max_conns:
                log.warning("too many connections, refusing client")
                writer.close()
                return
            cid = self.alloc_id()
            if cid is None:
                writer.close()
                return
            c = Conn(self, cid, True, service)
            c.reader, c.writer = reader, writer
            self.conns[c.key] = c
            log.info("%s: local client %s -> service %d", c.label(), writer.get_extra_info("peername"), service)
            self.kick.set()
        return handle

    # ---- acceptor side ------------------------------------------------------------------------
    async def accept(self, conn, target):
        try:
            r, w = await asyncio.wait_for(asyncio.open_connection(*target), self.cfg.connect_timeout)
        except Exception as e:
            log.warning("%s: connect to %s:%s failed: %s", conn.label(), target[0], target[1], e)
            conn.abort(True, "connect failed")
            return
        if conn.state == "closed":
            w.close()
            return
        conn.reader, conn.writer = r, w
        self.ctrl.append(encode_frame(conn.wire_type(T_OPEN_ACK), conn.cid, 0))
        conn.establish()

    # ---- radio input (call from the event loop thread) ------------------------------------------
    def on_serial_bytes(self, data):
        for f in self.parser.feed(data):
            self.stats["frames_rx"] += 1
            try:
                self.on_frame(*f)
            except Exception:
                log.exception("error handling frame")
        self.kick.set()                  # replies queued while handling frames must go out now

    def on_frame(self, raw_type, cid, seq, payload):
        from_init = bool(raw_type & FLAG_INIT)
        ftype = raw_type & 0x7F
        key = (cid, not from_init)
        conn = self.conns.get(key)
        mine = FLAG_INIT if key[1] else 0          # flag for frames we send about this key
        if ftype == T_OPEN:
            if not from_init:
                return
            if conn is not None:
                if conn.state == "open":
                    self.ctrl.append(encode_frame(mine | T_OPEN_ACK, cid, 0))
                return
            service = payload[0] if payload else 0
            target = self.services.get(service)
            if target is None or len(self.conns) >= self.cfg.max_conns:
                log.warning("OPEN for unknown service %d or too many connections", service)
                self.ctrl.append(encode_frame(mine | T_RST, cid, 0))
                return
            conn = Conn(self, cid, False, service)
            self.conns[key] = conn
            conn.task = asyncio.ensure_future(self.accept(conn, target))
            return
        if conn is None:
            if ftype == T_DATA:
                self.ctrl.append(encode_frame(mine | T_RST, cid, 0))
            elif ftype == T_FIN:                     # finished long ago, just confirm
                self.ctrl.append(encode_frame(mine | T_ACK, cid, seq + 1, b"\0\0\0\0"))
            self.kick.set()
            return
        if ftype == T_OPEN_ACK:
            if conn.state == "opening":
                conn.establish()
        elif ftype in (T_DATA, T_FIN):
            if conn.state == "opening":              # OPEN_ACK lost, the data proves the peer is up
                conn.establish()
            if conn.state == "open":
                conn.rx_item(seq, ftype, payload)
        elif ftype == T_ACK:
            if conn.state == "open":
                conn.on_ack(seq, payload)
        elif ftype == T_RST:
            conn.abort(False, "reset by peer")
        self.kick.set()

    # ---- transmit scheduler -----------------------------------------------------------------
    def pick(self, now):
        for c in list(self.conns.values()):
            if c.linger_until is not None and now >= c.linger_until:
                c.state = "closed"
                self.conns.pop(c.key, None)
        if self.ctrl:
            return self.ctrl.popleft()
        conns = list(self.conns.values())
        for c in conns:
            f = c.pending_ctrl(now)
            if f:
                return f
        n = len(conns)
        for k in range(n):
            c = conns[(self.rr + k) % n]
            f = c.next_data_frame(now)
            if f:
                self.rr = (self.rr + k + 1) % n
                return f
        return None

    def next_deadline(self):
        d = None
        for c in self.conns.values():
            x = c.next_deadline()
            if x is not None and (d is None or x < d):
                d = x
        return d

    async def tx_loop(self):
        cfg = self.cfg
        while True:
            now = time.monotonic()
            if now < self.next_free:
                await asyncio.sleep(self.next_free - now)
                continue
            self.kick.clear()
            frame = self.pick(now)
            if frame is None:
                d = self.next_deadline()
                timeout = None if d is None else max(0.001, d - now)
                try:
                    await asyncio.wait_for(self.kick.wait(), timeout)
                except asyncio.TimeoutError:
                    pass
                continue
            self.next_free = now + len(frame) * cfg.bits_per_byte / float(cfg.max_bps) + cfg.guard_ms / 1000.0
            self.bytes_tx += len(frame)
            self.stats["frames_tx"] += 1
            if frame[2] & 0x7F == T_DATA:
                self.stats["bytes_tx"] += len(frame) - OVERHEAD
            self.write(frame)

    async def stats_loop(self, interval):
        last_t, last_b = time.monotonic(), 0
        while True:
            await asyncio.sleep(interval)
            now = time.monotonic()
            rate = (self.bytes_tx - last_b) * self.cfg.bits_per_byte / (now - last_t)
            last_t, last_b = now, self.bytes_tx
            log.info("stats: conns=%d tx_frames=%d rx_frames=%d bad_rx=%d retx=%d acks=%d payload tx/rx=%d/%d B "
                     "line_rate=%.0f bit/s rto=%.1fs", len(self.conns), self.stats["frames_tx"],
                     self.stats["frames_rx"], self.parser.bad, self.stats["retx"], self.stats["ack_tx"],
                     self.stats["bytes_tx"], self.stats["bytes_rx"], rate, self.rto)


class DualSerialLink:
    """Two pyserial ports: the RX port is only read (reader thread), the TX port is only written (writer thread).
    Neither blocks the asyncio loop."""

    def __init__(self, tx_url, rx_url, baud, loop, on_bytes, on_error, rtscts=False, dsrdtr=False):
        import serial  # pip install pyserial
        kw = dict(baudrate=baud, bytesize=8, parity="N", stopbits=1, rtscts=rtscts, dsrdtr=dsrdtr)
        self.tx = serial.serial_for_url(tx_url, timeout=None, **kw)    # same speed for both ports
        try:
            self.rx = serial.serial_for_url(rx_url, timeout=0.1, **kw)
        except Exception:
            self.tx.close()
            raise
        self.loop, self.on_bytes, self.on_error = loop, on_bytes, on_error
        self.wq = queue.Queue()
        self.running = True
        threading.Thread(target=self._reader, name="serial-rx", daemon=True).start()
        threading.Thread(target=self._writer, name="serial-tx", daemon=True).start()

    def _reader(self):
        while self.running:
            try:
                data = self.rx.read(max(1, self.rx.in_waiting))
            except Exception as e:
                if self.running:
                    self.loop.call_soon_threadsafe(self.on_error, e)
                return
            if data:
                self.loop.call_soon_threadsafe(self.on_bytes, data)

    def _writer(self):
        while True:
            data = self.wq.get()
            if data is None:
                return
            try:
                self.tx.write(data)
            except Exception as e:
                if self.running:
                    self.loop.call_soon_threadsafe(self.on_error, e)
                return

    def write(self, data):
        self.wq.put(data)

    def close(self):
        self.running = False
        self.wq.put(None)
        for port in (self.tx, self.rx):
            try:
                port.close()
            except Exception:
                pass


# ------------------------------------------------------------------------------------------------
def parse_listen(spec):
    """[BIND:]PORT[=SERVICE]"""
    svc = 0
    if "=" in spec:
        spec, s = spec.rsplit("=", 1)
        svc = int(s)
    if ":" in spec:
        host, port = spec.rsplit(":", 1)
    else:
        host, port = "127.0.0.1", spec
    return host, int(port), svc


def parse_connect(spec):
    """[SERVICE=]HOST:PORT"""
    svc = 0
    if "=" in spec:
        s, spec = spec.split("=", 1)
        svc = int(s)
    host, port = spec.rsplit(":", 1)
    return svc, (host, int(port))


def build_parser():
    p = argparse.ArgumentParser(description="Full duplex TCP <-> LoRa tunnel with separate TX and RX serial ports",
                                formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    p.add_argument("--tx-port", required=True,
                   help="serial port used ONLY to send (/dev/ttyUSB0, COM5, or any pyserial URL)")
    p.add_argument("--rx-port", required=True, help="serial port used ONLY to receive")
    p.add_argument("--listen", action="append", default=[], metavar="[BIND:]PORT[=SERVICE]",
                   help="accept local TCP clients and forward them to the other side (repeatable). "
                        "Default bind 127.0.0.1, use 0.0.0.0:PORT to listen on all interfaces")
    p.add_argument("--connect", action="append", default=[], metavar="[SERVICE=]HOST:PORT",
                   help="where connections coming from the other side are sent to (repeatable)")
    g = p.add_argument_group("speed / link settings")
    g.add_argument("--baud", type=int, default=9600, help="baud rate, used for both serial ports")
    g.add_argument("--max-bps", type=int, default=4000, help="max transmit rate of this node (TX port) in bit/s")
    g.add_argument("--bits-per-byte", type=int, default=10,
                   help="bits counted per byte for --max-bps (10 = with start/stop bit, 8 = data bits only)")
    g.add_argument("--frame-size", type=int, default=240, help="max frame (packet) size in bytes")
    g.add_argument("--guard-ms", type=int, default=20, help="idle time between two frames on the TX port")
    g.add_argument("--rtscts", action="store_true", help="enable RTS/CTS flow control on both ports")
    g = p.add_argument_group("protocol tuning")
    g.add_argument("--window", type=int, default=16, help="frames in flight per direction (1..32)")
    g.add_argument("--ack-delay-ms", type=int, default=400, help="delay before an ACK is sent")
    g.add_argument("--ack-every", type=int, default=4, help="send an ACK at the latest after N frames")
    g.add_argument("--rto-ms", type=int, default=0, help="initial retransmit timeout (0 = derive from speed)")
    g.add_argument("--max-retries", type=int, default=12, help="transmissions of one frame before giving up")
    g.add_argument("--connect-timeout", type=float, default=10.0, help="TCP connect timeout in s")
    g.add_argument("--max-conns", type=int, default=16, help="max simultaneous tunnelled connections")
    p.add_argument("--stats", type=float, default=0, metavar="SECONDS", help="log statistics every N seconds")
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return p


def config_from_args(a):
    return Config(baud=a.baud, max_bps=a.max_bps, bits_per_byte=a.bits_per_byte, guard_ms=a.guard_ms,
                  frame_size=a.frame_size, window=a.window, ack_delay=a.ack_delay_ms / 1000.0,
                  ack_every=a.ack_every, rto=a.rto_ms / 1000.0, max_retries=a.max_retries,
                  connect_timeout=a.connect_timeout, max_conns=a.max_conns)


async def amain(a):
    cfg = config_from_args(a)
    loop = asyncio.get_running_loop()
    services = dict(parse_connect(s) for s in a.connect)
    holder = {}
    stop = loop.create_future()

    def serial_error(e):
        log.error("serial port error: %s", e)
        if not stop.done():
            stop.set_result(None)

    link = DualSerialLink(a.tx_port, a.rx_port, cfg.baud, loop, lambda d: holder["t"].on_serial_bytes(d),
                          serial_error, rtscts=a.rtscts)
    tun = Tunnel(cfg, link.write, services)
    holder["t"] = tun
    tun.tasks.append(asyncio.ensure_future(tun.tx_loop()))
    if a.stats > 0:
        tun.tasks.append(asyncio.ensure_future(tun.stats_loop(a.stats)))
    servers = []
    for spec in a.listen:
        host, port, svc = parse_listen(spec)
        servers.append(await asyncio.start_server(tun.make_client_handler(svc), host, port))
        log.info("listening on %s:%d -> remote service %d", host, port, svc)
    for svc, (h, p) in sorted(services.items()):
        log.info("remote service %d -> %s:%d", svc, h, p)
    log.info("TX port %s, RX port %s, both @ %d baud, TX cap %d bit/s (%d bit/byte), frames <= %d bytes "
             "(%d payload), window %d, rto %.1fs", a.tx_port, a.rx_port, cfg.baud, cfg.max_bps, cfg.bits_per_byte,
             cfg.frame_size, tun.max_payload, cfg.window, cfg.rto)
    try:
        await stop
    finally:
        for t in tun.tasks:
            t.cancel()
        for s in servers:
            s.close()
        link.close()


def main():
    a = build_parser().parse_args()
    logging.basicConfig(level=getattr(logging, a.log_level), format="%(asctime)s %(levelname)s %(message)s")
    if a.tx_port == a.rx_port:
        print("--tx-port and --rx-port must be two different serial ports "
              "(use lora_tunnel.py for a single shared port)", file=sys.stderr)
        return 2
    if not a.listen and not a.connect:
        print("nothing to do: give at least one --listen or --connect", file=sys.stderr)
        return 2
    try:
        asyncio.run(amain(a))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
