"""
API Performance Monitor - Python Backend
Monitors real HTTP endpoints and reports latency, status codes,
error rates, and uptime stats.

Install:
    pip install requests rich schedule

Run:
    python api_monitor.py
"""

import time
import statistics
import threading
import schedule
from datetime import datetime, timedelta
from collections import deque

import requests
from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.panel import Panel
from rich.columns import Columns
from rich.text import Text
from rich import box

console = Console()

# ── Configuration ─────────────────────────────────────────────────────────────
ENDPOINTS = [
    {"name": "JSONPlaceholder Posts",  "url": "https://jsonplaceholder.typicode.com/posts/1",  "method": "GET",  "timeout": 5},
    {"name": "JSONPlaceholder Users",  "url": "https://jsonplaceholder.typicode.com/users/1",  "method": "GET",  "timeout": 5},
    {"name": "HTTPBin GET",            "url": "https://httpbin.org/get",                        "method": "GET",  "timeout": 5},
    {"name": "HTTPBin Status 200",     "url": "https://httpbin.org/status/200",                 "method": "GET",  "timeout": 5},
    {"name": "GitHub API",             "url": "https://api.github.com",                         "method": "GET",  "timeout": 5},
]

HISTORY_SIZE   = 50   # data points kept per endpoint
CHECK_INTERVAL = 10   # seconds between checks


# ── Data store ────────────────────────────────────────────────────────────────
class EndpointStats:
    def __init__(self, name: str, url: str, method: str, timeout: int):
        self.name    = name
        self.url     = url
        self.method  = method
        self.timeout = timeout

        self.latencies:    deque[float] = deque(maxlen=HISTORY_SIZE)
        self.status_codes: deque[int]   = deque(maxlen=HISTORY_SIZE)
        self.timestamps:   deque[str]   = deque(maxlen=HISTORY_SIZE)
        self.errors:       deque[bool]  = deque(maxlen=HISTORY_SIZE)

        self.total_checks = 0
        self.total_errors = 0
        self.last_checked = "Never"
        self.last_status  = None
        self.last_latency = None

    # ── Probe ────────────────────────────────────────────────────────────────
    def probe(self):
        self.total_checks += 1
        ts = datetime.now().strftime("%H:%M:%S")
        try:
            start    = time.perf_counter()
            response = requests.request(self.method, self.url, timeout=self.timeout)
            latency  = (time.perf_counter() - start) * 1000  # ms

            is_error = response.status_code >= 400

            self.latencies.append(round(latency, 2))
            self.status_codes.append(response.status_code)
            self.errors.append(is_error)
            self.last_status  = response.status_code
            self.last_latency = round(latency, 2)

        except requests.exceptions.Timeout:
            self.latencies.append(self.timeout * 1000)
            self.status_codes.append(0)
            self.errors.append(True)
            self.total_errors += 1
            self.last_status  = "TIMEOUT"
            self.last_latency = self.timeout * 1000

        except requests.exceptions.ConnectionError:
            self.latencies.append(None)
            self.status_codes.append(0)
            self.errors.append(True)
            self.total_errors += 1
            self.last_status  = "CONN ERR"
            self.last_latency = None

        except Exception as e:
            self.errors.append(True)
            self.total_errors += 1
            self.last_status  = f"ERR"
            self.last_latency = None

        if self.errors and self.errors[-1]:
            self.total_errors += 1 if self.total_checks == 1 else 0  # avoid double count

        self.timestamps.append(ts)
        self.last_checked = ts

    # ── Computed metrics ─────────────────────────────────────────────────────
    @property
    def valid_latencies(self):
        return [l for l in self.latencies if l is not None]

    @property
    def avg_latency(self):
        v = self.valid_latencies
        return round(statistics.mean(v), 1) if v else None

    @property
    def p95_latency(self):
        v = sorted(self.valid_latencies)
        if not v:
            return None
        idx = max(0, int(len(v) * 0.95) - 1)
        return round(v[idx], 1)

    @property
    def min_latency(self):
        v = self.valid_latencies
        return round(min(v), 1) if v else None

    @property
    def max_latency(self):
        v = self.valid_latencies
        return round(max(v), 1) if v else None

    @property
    def error_rate(self):
        if not self.errors:
            return 0.0
        return round(sum(self.errors) / len(self.errors) * 100, 1)

    @property
    def uptime(self):
        return round(100 - self.error_rate, 2)

    @property
    def health(self):
        lat = self.avg_latency
        if lat is None or self.error_rate > 10:
            return "CRITICAL"
        if lat > 400 or self.error_rate > 3:
            return "DEGRADED"
        return "HEALTHY"

    @property
    def health_color(self):
        return {"HEALTHY": "green", "DEGRADED": "yellow", "CRITICAL": "red"}[self.health]

    def spark(self, width=15):
        """ASCII sparkline of recent latencies."""
        blocks = "▁▂▃▄▅▆▇█"
        v = self.valid_latencies[-width:]
        if not v:
            return "─" * width
        lo, hi = min(v), max(v)
        if lo == hi:
            return blocks[3] * len(v)
        return "".join(blocks[int((x - lo) / (hi - lo) * 7)] for x in v)


# ── Build Rich table ──────────────────────────────────────────────────────────
def build_table(stats_list: list[EndpointStats]) -> Table:
    table = Table(
        box=box.SIMPLE_HEAVY,
        border_style="bright_black",
        header_style="bold cyan",
        show_lines=True,
        expand=True,
    )

    table.add_column("Endpoint",      style="bold white",  min_width=22)
    table.add_column("Status",        justify="center",    min_width=10)
    table.add_column("Last Code",     justify="center",    min_width=10)
    table.add_column("Latency (ms)",  justify="right",     min_width=11)
    table.add_column("Avg (ms)",      justify="right",     min_width=9)
    table.add_column("P95 (ms)",      justify="right",     min_width=9)
    table.add_column("Err %",         justify="right",     min_width=7)
    table.add_column("Uptime %",      justify="right",     min_width=9)
    table.add_column("Trend",         justify="left",      min_width=16)
    table.add_column("Checked",       justify="center",    min_width=10)

    for s in stats_list:
        lat_str  = f"{s.last_latency:.0f}" if s.last_latency else "—"
        avg_str  = f"{s.avg_latency}"      if s.avg_latency  else "—"
        p95_str  = f"{s.p95_latency}"      if s.p95_latency  else "—"

        code     = str(s.last_status) if s.last_status else "—"
        code_col = "green" if isinstance(s.last_status, int) and s.last_status < 400 else "red"

        err_col  = "green" if s.error_rate < 3 else ("yellow" if s.error_rate < 10 else "red")
        upt_col  = "green" if s.uptime > 99    else ("yellow" if s.uptime > 95    else "red")
        lat_col  = "green" if (s.last_latency or 999) < 200 else ("yellow" if (s.last_latency or 999) < 400 else "red")

        table.add_row(
            s.name,
            Text(s.health, style=f"bold {s.health_color}"),
            Text(code,     style=code_col),
            Text(lat_str,  style=lat_col),
            avg_str,
            p95_str,
            Text(f"{s.error_rate}%", style=err_col),
            Text(f"{s.uptime}%",     style=upt_col),
            Text(s.spark(),          style="bright_black"),
            s.last_checked,
        )

    return table


def build_summary(stats_list: list[EndpointStats]) -> str:
    healthy  = sum(1 for s in stats_list if s.health == "HEALTHY")
    degraded = sum(1 for s in stats_list if s.health == "DEGRADED")
    critical = sum(1 for s in stats_list if s.health == "CRITICAL")

    all_lat = [s.avg_latency for s in stats_list if s.avg_latency]
    global_avg = round(statistics.mean(all_lat), 1) if all_lat else "—"

    return (
        f"[bold green]● {healthy} HEALTHY[/]  "
        f"[bold yellow]● {degraded} DEGRADED[/]  "
        f"[bold red]● {critical} CRITICAL[/]  "
        f"  [dim]Global avg latency:[/] [bold]{global_avg}ms[/]"
        f"  [dim]Next check in[/] [bold]{CHECK_INTERVAL}s[/]"
    )


# ── Monitoring loop ───────────────────────────────────────────────────────────
def run_monitor():
    stats_list = [EndpointStats(**ep) for ep in ENDPOINTS]
    lock = threading.Lock()

    def probe_all():
        threads = []
        for s in stats_list:
            t = threading.Thread(target=s.probe, daemon=True)
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

    # Initial probe
    console.print("[bold cyan]API Performance Monitor[/] — initial probe...\n")
    probe_all()

    # Schedule repeating probes
    schedule.every(CHECK_INTERVAL).seconds.do(probe_all)

    with Live(console=console, refresh_per_second=1, screen=False) as live:
        while True:
            schedule.run_pending()
            with lock:
                panel = Panel(
                    build_table(stats_list),
                    title=f"[bold cyan]API Performance Monitor[/]  [dim]{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}[/]",
                    subtitle=build_summary(stats_list),
                    border_style="cyan",
                    padding=(0, 1),
                )
                live.update(panel)
            time.sleep(1)


# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    try:
        run_monitor()
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Monitor stopped.[/]")
