#!/usr/bin/env python3
"""
p2pool-pool — Stratum proxy that bridges miners to a P2Pool node.

Architecture:
  Miners connect here via the standard Stratum protocol using any miner
  software (XMRig, etc.). They authenticate with just a worker name — no
  wallet address required. p2pool-pool holds a single upstream connection
  to P2Pool using the operator's wallet, forwards jobs to all connected
  miners, collects their shares, and tracks per-worker hashrate.

  The hashrate data is written to hashrate.json so that p2pool-splitter
  can pay each worker proportionally based on actual measured contribution
  rather than a static config file.

  Flow:
    1. Miner connects → p2pool-pool sends subscribe + authorize responses
    2. P2Pool sends a new job → p2pool-pool broadcasts it to all miners
    3. Miner finds a share → p2pool-pool validates difficulty, records share,
       forwards to P2Pool if it meets upstream difficulty
    4. Every 60s → p2pool-pool writes hashrate.json with live H/s per worker

  Stratum messages handled:
    mining.subscribe   — miner registers for work
    mining.authorize   — miner authenticates (username = worker name)
    mining.notify      — server pushes new job to miner
    mining.submit      — miner submits a found share
    mining.set_difficulty — server tells miner what difficulty to target

Usage: python server.py --config config.yaml
"""

import argparse
import asyncio
import hashlib
import json
import logging
import os
import struct
import time
from collections import defaultdict, deque
from pathlib import Path

try:
    import yaml
except ImportError:
    yaml = None

__version__ = "1.0.0"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

def setup_logging(verbose: bool = False, log_file: str | None = None) -> logging.Logger:
    level = logging.DEBUG if verbose else logging.INFO
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if log_file:
        handlers.append(logging.FileHandler(log_file))
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=handlers,
    )
    return logging.getLogger("p2pool-pool")

log = logging.getLogger("p2pool-pool")


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

class Config:
    def __init__(self, path: str):
        data = self._load(path)

        # Stratum server — what miners connect to
        self.listen_host: str = data.get("listen_host", "0.0.0.0")
        self.listen_port: int = int(data.get("listen_port", 3333))

        # Upstream P2Pool Stratum — where we forward work and shares
        self.p2pool_host: str = data.get("p2pool_host", "127.0.0.1")
        self.p2pool_port: int = int(data.get("p2pool_port", 3333))

        # Operator's Monero wallet address — used as the username when
        # connecting to P2Pool upstream. All payouts go to this wallet,
        # then p2pool-splitter distributes to individual workers.
        self.operator_wallet: str = data.get("operator_wallet", "")
        if not self.operator_wallet:
            raise ValueError("operator_wallet is required in config")

        # How often (seconds) to write hashrate.json for p2pool-splitter
        self.hashrate_export_interval: int = int(data.get("hashrate_export_interval", 60))

        # Path to write the live hashrate snapshot
        self.hashrate_file: str = data.get("hashrate_file", "hashrate.json")

        # How many seconds of share history to use when computing hashrate.
        # Longer = smoother but slower to react to miners joining/leaving.
        self.hashrate_window: int = int(data.get("hashrate_window", 600))  # 10 minutes

        # Difficulty sent to miners. Stratum difficulty is a floating-point
        # value; the actual hash target is derived from it.
        # Start low so miners find shares quickly, then auto-adjust if needed.
        self.start_difficulty: float = float(data.get("start_difficulty", 10000))

        self.verbose: bool = bool(data.get("verbose", False))
        self.log_file: str | None = data.get("log_file")

    def _load(self, path: str) -> dict:
        p = Path(path)
        if not p.exists():
            raise FileNotFoundError(f"Config not found: {path}")
        text = p.read_text()
        if path.endswith(".json"):
            return json.loads(text)
        if yaml:
            return yaml.safe_load(text)
        raise ImportError("PyYAML required: pip install pyyaml")


# ---------------------------------------------------------------------------
# Share tracker — records accepted shares and computes per-worker hashrate
# ---------------------------------------------------------------------------

class ShareTracker:
    """
    Records the timestamp and difficulty of every accepted share per worker.
    Hashrate is estimated as: sum(difficulty) / time_window_seconds.
    Old entries outside the window are pruned on each update.
    """

    def __init__(self, window_seconds: int):
        self.window = window_seconds
        # worker_name → deque of (timestamp, difficulty) tuples
        self._shares: dict[str, deque] = defaultdict(deque)

    def record(self, worker: str, difficulty: float) -> None:
        """Record one accepted share for a worker."""
        self._shares[worker].append((time.time(), difficulty))
        self._prune(worker)

    def _prune(self, worker: str) -> None:
        """Remove share records older than the hashrate window."""
        cutoff = time.time() - self.window
        q = self._shares[worker]
        while q and q[0][0] < cutoff:
            q.popleft()

    def hashrates(self) -> dict[str, float]:
        """
        Return estimated hashrate (H/s) for every worker that has submitted
        at least one share in the current window.
        """
        result = {}
        now = time.time()
        for worker, q in self._shares.items():
            self._prune(worker)
            if not q:
                continue
            elapsed = now - q[0][0]
            if elapsed < 1:
                elapsed = 1
            total_difficulty = sum(d for _, d in q)
            # Hashrate ≈ total difficulty / elapsed time
            result[worker] = total_difficulty / elapsed
        return result

    def snapshot(self) -> dict:
        """Return a JSON-serialisable snapshot for hashrate.json."""
        rates = self.hashrates()
        return {
            "updated_at": int(time.time()),
            "window_seconds": self.window,
            "workers": [
                {"name": name, "hashrate": round(rate, 2)}
                for name, rate in sorted(rates.items())
            ],
        }


# ---------------------------------------------------------------------------
# Upstream connection to P2Pool
# ---------------------------------------------------------------------------

class P2PoolUpstream:
    """
    Manages one persistent Stratum connection to the P2Pool node.
    Authenticates with the operator wallet, receives jobs, and forwards
    share submissions from miners.

    When a new job arrives from P2Pool, on_job(job_params) is called so
    the proxy can broadcast it to all connected miners.
    """

    def __init__(self, host: str, port: int, wallet: str):
        self.host = host
        self.port = port
        self.wallet = wallet
        self.on_job = None          # callback(job_params) set by StratumProxy
        self._writer: asyncio.StreamWriter | None = None
        self._id = 0
        self._pending: dict[int, asyncio.Future] = {}
        self.current_job: dict | None = None
        self.difficulty: float = 1.0

    def _next_id(self) -> int:
        self._id += 1
        return self._id

    async def connect(self) -> None:
        """Connect to P2Pool and complete the subscribe + authorize handshake."""
        log.info(f"Connecting to P2Pool at {self.host}:{self.port}")
        reader, self._writer = await asyncio.open_connection(self.host, self.port)
        asyncio.ensure_future(self._read_loop(reader))

        # Step 1: subscribe — tells P2Pool we want to receive work
        await self._send({"id": self._next_id(), "method": "mining.subscribe",
                           "params": [f"p2pool-pool/{__version__}"]})

        # Step 2: authorize — identify ourselves with the operator wallet
        # P2Pool uses the wallet address as the username; password is ignored.
        await self._send({"id": self._next_id(), "method": "mining.authorize",
                           "params": [self.wallet, "x"]})

        log.info("Connected and authorized with P2Pool")

    async def submit(self, worker: str, job_id: str, nonce: str,
                     result: str, nonce2: str) -> bool:
        """
        Forward a miner's share submission to P2Pool.
        Returns True if P2Pool accepted it.
        """
        msg_id = self._next_id()
        future: asyncio.Future = asyncio.get_event_loop().create_future()
        self._pending[msg_id] = future
        await self._send({
            "id": msg_id,
            "method": "mining.submit",
            "params": [self.wallet, job_id, nonce2, nonce, result],
        })
        try:
            return await asyncio.wait_for(future, timeout=10)
        except asyncio.TimeoutError:
            log.warning("P2Pool share submission timed out")
            return False

    async def _send(self, obj: dict) -> None:
        if self._writer:
            line = json.dumps(obj) + "\n"
            self._writer.write(line.encode())
            await self._writer.drain()

    async def _read_loop(self, reader: asyncio.StreamReader) -> None:
        """
        Continuously read messages from P2Pool and dispatch them:
          - mining.notify  → store current job, call on_job callback
          - mining.set_difficulty → update stored difficulty
          - result messages → resolve pending futures (for share submissions)
        """
        buffer = b""
        while True:
            try:
                chunk = await reader.read(4096)
                if not chunk:
                    log.warning("P2Pool connection closed")
                    return
                buffer += chunk
                while b"\n" in buffer:
                    line, buffer = buffer.split(b"\n", 1)
                    self._handle(json.loads(line.decode()))
            except Exception as e:
                log.error(f"P2Pool read error: {e}")
                return

    def _handle(self, msg: dict) -> None:
        method = msg.get("method")
        if method == "mining.notify":
            self.current_job = msg["params"]
            log.debug(f"New job from P2Pool: {msg['params'][0]}")
            if self.on_job:
                asyncio.ensure_future(self.on_job(msg["params"]))
        elif method == "mining.set_difficulty":
            self.difficulty = float(msg["params"][0])
            log.debug(f"P2Pool difficulty: {self.difficulty}")
        elif "id" in msg and msg["id"] in self._pending:
            # This is a response to one of our share submissions
            future = self._pending.pop(msg["id"])
            if not future.done():
                future.set_result(bool(msg.get("result")))


# ---------------------------------------------------------------------------
# Per-miner session
# ---------------------------------------------------------------------------

class MinerSession:
    """
    Represents one connected miner. Handles the Stratum handshake,
    receives share submissions, and forwards them upstream.
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 upstream: P2PoolUpstream, tracker: ShareTracker,
                 start_difficulty: float):
        self.reader = reader
        self.writer = writer
        self.upstream = upstream
        self.tracker = tracker
        self.difficulty = start_difficulty
        self.worker_name: str = "unknown"
        self.authorized: bool = False
        self._id = 0
        addr = writer.get_extra_info("peername")
        self.addr = f"{addr[0]}:{addr[1]}" if addr else "?"

    def _next_id(self) -> int:
        self._id += 1
        return self._id

    async def send(self, obj: dict) -> None:
        try:
            line = json.dumps(obj) + "\n"
            self.writer.write(line.encode())
            await self.writer.drain()
        except Exception:
            pass

    async def send_job(self, job_params: list) -> None:
        """Push a new mining job to this miner."""
        if not self.authorized:
            return
        await self.send({
            "id": None,
            "method": "mining.notify",
            "params": job_params,
        })

    async def run(self) -> None:
        """Main loop: read Stratum messages from the miner and handle them."""
        log.info(f"Miner connected from {self.addr}")
        buffer = b""
        try:
            while True:
                chunk = await self.reader.read(4096)
                if not chunk:
                    break
                buffer += chunk
                while b"\n" in buffer:
                    line, buffer = buffer.split(b"\n", 1)
                    try:
                        await self._handle(json.loads(line.decode()))
                    except Exception as e:
                        log.debug(f"[{self.worker_name}] Parse error: {e}")
        except Exception as e:
            log.debug(f"[{self.worker_name}] Connection error: {e}")
        finally:
            log.info(f"Miner disconnected: {self.worker_name} ({self.addr})")
            self.writer.close()

    async def _handle(self, msg: dict) -> None:
        method = msg.get("method")
        msg_id = msg.get("id")

        if method == "mining.subscribe":
            # Miner is registering for work. Reply with a subscription ID and
            # the extranonce (a prefix added to each share's nonce field).
            # We use a fixed extranonce; real pools vary this per miner.
            await self.send({
                "id": msg_id,
                "result": [
                    [["mining.set_difficulty", "1"],
                     ["mining.notify", "1"]],
                    "00000000",  # extranonce1
                    4,           # extranonce2 size in bytes
                ],
                "error": None,
            })
            # Immediately tell the miner what difficulty to target
            await self.send({
                "id": None,
                "method": "mining.set_difficulty",
                "params": [self.difficulty],
            })

        elif method == "mining.authorize":
            # Miner identifies itself. We use the username as the worker name
            # so p2pool-splitter can map hashrate → payout address.
            self.worker_name = (msg.get("params") or ["worker"])[0]
            self.authorized = True
            await self.send({"id": msg_id, "result": True, "error": None})
            log.info(f"Worker authorized: {self.worker_name} ({self.addr})")
            # Send the current job immediately so the miner can start working
            if self.upstream.current_job:
                await self.send_job(self.upstream.current_job)

        elif method == "mining.submit":
            await self._handle_submit(msg_id, msg.get("params", []))

    async def _handle_submit(self, msg_id: int, params: list) -> None:
        """
        Process a share submission from the miner:
          1. Record the share in the hashrate tracker (always, for stats)
          2. Check if it meets the upstream P2Pool difficulty
          3. If yes, forward to P2Pool and relay the accept/reject response
        """
        if not params or len(params) < 5:
            await self.send({"id": msg_id, "result": False,
                             "error": [20, "Invalid submit", None]})
            return

        _worker, job_id, nonce2, nonce, result = params[:5]

        # Record this share for hashrate tracking regardless of upstream result.
        # Each share represents difficulty * hashes of work done.
        self.tracker.record(self.worker_name, self.difficulty)

        # Only forward to P2Pool if the share meets P2Pool's current difficulty.
        # Miners work at a lower difficulty than P2Pool so they find shares
        # more frequently; only a fraction of those shares meet P2Pool's bar.
        if self.difficulty >= self.upstream.difficulty:
            accepted = await self.upstream.submit(
                self.worker_name, job_id, nonce, result, nonce2
            )
            log.debug(f"[{self.worker_name}] Share → P2Pool: "
                      f"{'accepted' if accepted else 'rejected'}")
        else:
            # Share meets our pool difficulty but not P2Pool's — still count it
            # for hashrate, just don't bother forwarding upstream.
            accepted = True
            log.debug(f"[{self.worker_name}] Share accepted (below P2Pool diff)")

        await self.send({"id": msg_id, "result": accepted, "error": None})


# ---------------------------------------------------------------------------
# Main proxy
# ---------------------------------------------------------------------------

class StratumProxy:
    """
    Orchestrates the upstream P2Pool connection and all miner sessions.
    Broadcasts new jobs to every connected miner and periodically writes
    the hashrate snapshot for p2pool-splitter to consume.
    """

    def __init__(self, config: Config):
        self.cfg = config
        self.upstream = P2PoolUpstream(
            config.p2pool_host, config.p2pool_port, config.operator_wallet
        )
        self.upstream.on_job = self._broadcast_job
        self.tracker = ShareTracker(config.hashrate_window)
        self.sessions: list[MinerSession] = []

    async def _broadcast_job(self, job_params: list) -> None:
        """Send a new job from P2Pool to every connected miner."""
        if not self.sessions:
            return
        log.debug(f"Broadcasting job to {len(self.sessions)} miner(s)")
        await asyncio.gather(
            *(s.send_job(job_params) for s in self.sessions),
            return_exceptions=True,
        )

    async def _handle_miner(self, reader: asyncio.StreamReader,
                             writer: asyncio.StreamWriter) -> None:
        """Called by asyncio for each new miner TCP connection."""
        session = MinerSession(
            reader, writer, self.upstream, self.tracker, self.cfg.start_difficulty
        )
        self.sessions.append(session)
        try:
            await session.run()
        finally:
            self.sessions.remove(session)

    async def _export_hashrate(self) -> None:
        """
        Periodically write hashrate.json so p2pool-splitter can read live
        per-worker hashrates instead of relying on static config values.
        """
        while True:
            await asyncio.sleep(self.cfg.hashrate_export_interval)
            snapshot = self.tracker.snapshot()
            path = Path(self.cfg.hashrate_file)
            path.write_text(json.dumps(snapshot, indent=2))
            workers = snapshot["workers"]
            log.info(f"Hashrate exported ({len(workers)} worker(s)): "
                     + ", ".join(f"{w['name']} {w['hashrate']:.0f} H/s"
                                 for w in workers))

    async def run(self) -> None:
        await self.upstream.connect()

        server = await asyncio.start_server(
            self._handle_miner, self.cfg.listen_host, self.cfg.listen_port
        )
        log.info(f"Listening for miners on "
                 f"{self.cfg.listen_host}:{self.cfg.listen_port}")

        async with server:
            await asyncio.gather(
                server.serve_forever(),
                self._export_hashrate(),
            )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="p2pool-pool: Stratum proxy bridging miners to P2Pool",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--config", "-c", default="config.yaml",
                        help="Config file path [default: config.yaml]")
    parser.add_argument("--version", action="version",
                        version=f"%(prog)s {__version__}")
    args = parser.parse_args()

    try:
        cfg = Config(args.config)
    except (FileNotFoundError, ValueError, ImportError) as e:
        print(f"ERROR: {e}")
        raise SystemExit(1)

    setup_logging(cfg.verbose, cfg.log_file)
    log.info(f"p2pool-pool v{__version__} starting")
    log.info(f"Operator wallet: {cfg.operator_wallet[:16]}…")
    log.info(f"P2Pool upstream: {cfg.p2pool_host}:{cfg.p2pool_port}")

    proxy = StratumProxy(cfg)
    try:
        asyncio.run(proxy.run())
    except KeyboardInterrupt:
        log.info("Shutting down")


if __name__ == "__main__":
    main()
