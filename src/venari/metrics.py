"""极简 Prometheus 指标注册表（避免额外依赖）。"""

from __future__ import annotations

import threading
from typing import Iterable

BUCKETS_MS = (1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000)


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, float] = {}
        self._hist: dict[str, list[int]] = {}
        self._gauges: dict[str, float] = {}

    @staticmethod
    def _key(name: str, labels: dict[str, str] | None) -> str:
        if not labels:
            return name
        parts = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
        return f"{name}{{{parts}}}"

    def inc(self, name: str, value: float = 1.0, labels: dict[str, str] | None = None) -> None:
        key = self._key(name, labels)
        with self._lock:
            self._counters[key] = self._counters.get(key, 0.0) + value

    def set_gauge(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        key = self._key(name, labels)
        with self._lock:
            self._gauges[key] = float(value)

    def observe_ms(self, name: str, value_ms: float,
                   labels: dict[str, str] | None = None) -> None:
        key = self._key(name, labels)
        with self._lock:
            slots = self._hist.get(key)
            if slots is None:
                slots = [0] * (len(BUCKETS_MS) + 3)  # buckets + sum + count + max
                self._hist[key] = slots
            for idx, bound in enumerate(BUCKETS_MS):
                if value_ms <= bound:
                    slots[idx] += 1
                    break
            else:
                slots[len(BUCKETS_MS)] += 1
            slots[len(BUCKETS_MS) + 1] += int(value_ms * 1000)
            slots[len(BUCKETS_MS) + 2] += 1
            # max 复用 _gauges
            current = self._gauges.get(key + "__max", 0.0)
            if value_ms > current:
                self._gauges[key + "__max"] = float(value_ms)

    def snapshot(self) -> dict[str, float]:
        with self._lock:
            out: dict[str, float] = dict(self._counters)
            out.update(self._gauges)
            return out

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            for key, value in sorted(self._counters.items()):
                lines.append(f"# TYPE {key.split('{')[0]} counter")
                lines.append(f"{key} {value:.0f}")
            for key, value in sorted(self._gauges.items()):
                if key.endswith("__max"):
                    continue
                lines.append(f"# TYPE {key.split('{')[0]} gauge")
                lines.append(f"{key} {value:g}")
            for key, slots in sorted(self._hist.items()):
                base = key.split("{")[0]
                labels = key[len(base) + 1:-1] if "{" in key else ""
                lines.append(f"# TYPE {base}_milliseconds histogram")
                running = 0
                for idx, bound in enumerate(BUCKETS_MS):
                    running += slots[idx]
                    suffix = f'le="{bound}"'
                    merged = f"{labels},{suffix}" if labels else suffix
                    lines.append(f"{base}_milliseconds_bucket{{{merged}}} {running}")
                total = slots[len(BUCKETS_MS) + 2]
                suffix = 'le="+Inf"'
                merged = f"{labels},{suffix}" if labels else suffix
                lines.append(f"{base}_milliseconds_bucket{{{merged}}} {total}")
                extra = f"{labels}," if labels else ""
                lines.append(f"{base}_milliseconds_sum{{{extra[:-1]}}} "
                             f"{slots[len(BUCKETS_MS) + 1] / 1000.0:.3f}")
                lines.append(f"{base}_milliseconds_count{{{extra[:-1]}}} {total}")
                lines.append(f"{base}_milliseconds_max{{{extra[:-1]}}} "
                             f"{self._gauges.get(key + '__max', 0.0):.3f}")
        return "\n".join(lines) + "\n"

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._hist.clear()
            self._gauges.clear()


def merge_histograms(items: Iterable[dict[str, int]]) -> dict[str, int]:  # pragma: no cover
    out: dict[str, int] = {}
    for item in items:
        for key, value in item.items():
            out[key] = out.get(key, 0) + value
    return out
