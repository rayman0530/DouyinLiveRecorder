# -*- coding: utf-8 -*-
"""按平台车道（lane）限速的探测调度器。

背景：项目原来用一个全局 ``Semaphore`` 控制“同一时间访问网络的线程数”，
但站点的限制通常是**按账号/设备**算的，和线程数无关。同一平台大量房间同时
探测会触发风控；而把一个平台的风控错误记进全局计数，又会连带限速其它平台。

这个模块提供最小可用的替代：每个平台一条车道，车道内串行 + 固定间隔发请求，
出错时按错误类型给该车道加冷却，不影响其它平台。

设计原则：
* 只做限速与冷却，不接管房间线程的生命周期（P0 阶段尽量少改动）；
* 未启用时 ``gate`` 直接放行，行为和原来一致，便于回退；
* ``acquire`` 阻塞时以 1 秒为粒度检查，便于退出。
"""

from __future__ import annotations

import random
import threading
import time

# 这些字样出现在异常信息里时，按“被风控/被限流”处理
_RISK_MARKERS = (
    "risk control",
    "风控",
    "验证码",
    "captcha",
    "forbidden",
    "x-tt-system-error",
    "登录信息已过期",
    "user doesn't login",
    "20003",
    "access denied",
)
_RATE_MARKERS = (
    "429",
    "too many requests",
    "rate limit",
    "限流",
    "频率",
    "请求过于频繁",
)

#: 错误类别
FAILURE_NONE = "none"
FAILURE_RISK = "risk"
FAILURE_RATE = "rate"
FAILURE_NETWORK = "network"


def classify_error(exc: BaseException | str) -> str:
    """把异常归类成 risk / rate / network，用于决定车道冷却策略。"""
    text = str(exc).lower() if not isinstance(exc, str) else exc.lower()
    if any(marker in text for marker in _RISK_MARKERS):
        return FAILURE_RISK
    if any(marker in text for marker in _RATE_MARKERS):
        return FAILURE_RATE
    return FAILURE_NETWORK


class Lane:
    """一条平台车道：固定最小请求间隔 + 出错冷却。"""

    def __init__(self, name: str, interval: float, cooldown: float) -> None:
        self.name = name
        self.interval = max(0.0, float(interval))
        self.cooldown = max(0.0, float(cooldown))
        self._lock = threading.Lock()
        self._next_at = 0.0
        self._blackout_until = 0.0
        self._failures = 0
        self.requests = 0
        self.skips = 0
        self.cooldowns = 0

    # -- 限速 ---------------------------------------------------------
    def acquire(self, stop_event: threading.Event | None = None) -> bool:
        """阻塞直到轮到本车道发请求；stop_event 置位时返回 False。"""
        while True:
            if stop_event is not None and stop_event.is_set():
                return False
            with self._lock:
                now = time.monotonic()
                wait = max(self._next_at - now, self._blackout_until - now)
                if wait <= 0:
                    self._next_at = now + self.interval
                    self.requests += 1
                    return True
            time.sleep(min(wait, 1.0))

    # -- 结果上报 -----------------------------------------------------
    def report_success(self) -> None:
        with self._lock:
            self._failures = 0

    def report_failure(self, kind: str) -> None:
        with self._lock:
            self._failures += 1
            if kind in (FAILURE_RISK, FAILURE_RATE):
                until = time.monotonic() + self.cooldown
                if until > self._blackout_until:
                    self._blackout_until = until
                    self.cooldowns += 1
                    self.skips += 1

    def remaining_cooldown(self) -> float:
        with self._lock:
            return max(0.0, self._blackout_until - time.monotonic())

    def stats(self) -> dict:
        with self._lock:
            return {
                "lane": self.name,
                "requests": self.requests,
                "failures": self._failures,
                "cooldowns": self.cooldowns,
                "cooldown_left": round(max(0.0, self._blackout_until - time.monotonic()), 1),
            }


class Scheduler:
    """平台车道集合。``enabled=False`` 时所有调用退化为无操作。"""

    def __init__(
            self,
            enabled: bool = True,
            interval: float = 1.0,
            cooldown: float = 120.0,
            stop_event: threading.Event | None = None,
    ) -> None:
        self.enabled = bool(enabled)
        self.interval = max(0.0, float(interval))
        self.cooldown = max(0.0, float(cooldown))
        self.stop_event = stop_event
        self._lanes: dict[str, Lane] = {}
        self._lock = threading.Lock()

    def lane(self, platform: str) -> Lane:
        with self._lock:
            lane = self._lanes.get(platform)
            if lane is None:
                lane = Lane(platform, self.interval, self.cooldown)
                self._lanes[platform] = lane
            return lane

    def gate(self, platform: str):
        """上下文管理器：进入前按车道限速，未启用时直接放行。"""
        if not self.enabled:
            return _NullGate()
        return _LaneGate(self.lane(platform), self.stop_event)

    def report_success(self, platform: str) -> None:
        if self.enabled:
            self.lane(platform).report_success()

    def report_failure(self, platform: str, exc: BaseException | str) -> str:
        kind = classify_error(exc)
        if self.enabled:
            self.lane(platform).report_failure(kind)
        return kind

    def startup_delay(self, max_seconds: float = 60.0) -> float:
        """启动错峰：避免所有房间在同一秒发起第一次探测。"""
        if not self.enabled or max_seconds <= 0:
            return 0.0
        return random.uniform(0.0, max_seconds)

    def snapshot(self) -> list[dict]:
        with self._lock:
            lanes = list(self._lanes.values())
        return [lane.stats() for lane in lanes]


class _NullGate:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _LaneGate:
    def __init__(self, lane: Lane, stop_event: threading.Event | None) -> None:
        self._lane = lane
        self._stop_event = stop_event

    def __enter__(self):
        self._lane.acquire(self._stop_event)
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


__all__ = [
    "FAILURE_NETWORK",
    "FAILURE_NONE",
    "FAILURE_RATE",
    "FAILURE_RISK",
    "Lane",
    "Scheduler",
    "classify_error",
]
