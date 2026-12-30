"""Deterministic fault engine for the mock LLM (§7.8)."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

_ROLL_SPACE = 10_000


def fault_roll(seed: int, index: int) -> int:
    """``sha256(f"{seed}:{index}") % 10_000`` — same inputs, same fault in every CI run."""
    return int(hashlib.sha256(f"{seed}:{index}".encode()).hexdigest(), 16) % _ROLL_SPACE


def is_selected(seed: int, index: int, rate: float) -> bool:
    return fault_roll(seed, index) < round(rate * _ROLL_SPACE)


class FaultConfig(BaseModel):
    """Body of ``PUT /__faults`` (replaces the whole config)."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["none", "error", "latency", "timeout", "stream_drop"] = "none"
    rate: float = Field(default=1.0, ge=0.0, le=1.0)
    status: int = Field(default=500, ge=400, le=599)
    retry_after_s: float = Field(default=1.0, ge=0.0)
    latency_ms: int = Field(default=0, ge=0)
    jitter_ms: int = Field(default=0, ge=0)
    ttft_ms: int = Field(default=0, ge=0)
    tokens_per_s: float = Field(default=200.0, ge=0.0)  # 0 = unpaced
    drop_after_chunks: int = Field(default=3, ge=0)
    fixed_completion_tokens: int | None = Field(default=None, ge=0)
    seed: int = 1
    fail_next_n: int = Field(default=0, ge=0)


@dataclass(frozen=True, slots=True)
class FaultDecision:
    index: int
    error_status: int | None = None
    hang: bool = False
    latency_s: float = 0.0
    drop_after_chunks: int | None = None


class FaultEngine:
    def __init__(self) -> None:
        self.config = FaultConfig()
        self.fail_remaining = 0
        self._index = 0

    def set(self, config: FaultConfig) -> None:
        self.config = config
        self.fail_remaining = config.fail_next_n

    def reset(self) -> None:
        self.set(FaultConfig())
        self._index = 0

    def next_decision(self) -> FaultDecision:
        """Consume one request index and decide what (if anything) to inject."""
        index = self._index
        self._index += 1
        cfg = self.config
        if self.fail_remaining > 0:
            self.fail_remaining -= 1
            return FaultDecision(index, error_status=cfg.status)
        if cfg.mode == "none" or not is_selected(cfg.seed, index, cfg.rate):
            return FaultDecision(index)
        if cfg.mode == "error":
            return FaultDecision(index, error_status=cfg.status)
        if cfg.mode == "timeout":
            return FaultDecision(index, hang=True)
        if cfg.mode == "stream_drop":
            return FaultDecision(index, drop_after_chunks=cfg.drop_after_chunks)
        jitter = 0
        if cfg.jitter_ms:
            jitter = int(hashlib.sha256(f"{cfg.seed}:{index}:j".encode()).hexdigest(), 16) % (
                cfg.jitter_ms + 1
            )
        return FaultDecision(index, latency_s=(cfg.latency_ms + jitter) / 1000)
