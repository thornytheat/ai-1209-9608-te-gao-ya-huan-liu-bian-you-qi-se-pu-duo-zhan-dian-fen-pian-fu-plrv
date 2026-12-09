"""Contracts for switching-transient gating and calibration snapshot fencing."""

from __future__ import annotations

from dataclasses import dataclass, field


class ArbiterFenceError(RuntimeError):
    """Raised when a batch violates the active calibration version or shard fence."""


@dataclass(frozen=True)
class SnapshotFenceState:
    """Active version and shard fence synchronized from the checkpoint ledger."""

    active_calib_version: str
    active_lock_rev: int
    invalidated_versions: frozenset[str] = frozenset()
    retracted_shards: frozenset[str] = frozenset()

    def is_version_allowed(self, calib_version: str) -> bool:
        return (
            calib_version == self.active_calib_version
            and calib_version not in self.invalidated_versions
        )

    def find_retracted(self, shard_ids: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(sorted(sid for sid in shard_ids if sid in self.retracted_shards))


@dataclass(frozen=True)
class ArbitrationDecision:
    """Result of transient-spike gating and snapshot fence evaluation."""

    accepted: bool
    attenuation_factor: float
    classification: str
    reason: str
    calib_version: str
    peak_z_magnitude: float
    coherent_elevated_channels: int
    blocked_shards: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        return {
            "accepted": self.accepted,
            "attenuation_factor": self.attenuation_factor,
            "classification": self.classification,
            "reason": self.reason,
            "calib_version": self.calib_version,
            "peak_z_magnitude": self.peak_z_magnitude,
            "coherent_elevated_channels": self.coherent_elevated_channels,
            "blocked_shards": list(self.blocked_shards),
        }


@dataclass(frozen=True)
class ShiftScopeDecision:
    """Arbitrated output scope for the current shift at sparse-station sites.

    The scope is causal (only shards received at or before ``shift_cutoff_ts_ms``)
    and strictly local: stations that did not report are listed as absent and are
    never imputed from neighbor-station data, so local gas ratios stay unbiased.
    """

    shift_id: str
    shift_cutoff_ts_ms: int
    expected_stations: tuple[str, ...]
    reported_stations: tuple[str, ...]
    absent_stations: tuple[str, ...]
    in_scope_shards: tuple[str, ...]
    deferred_shards: tuple[str, ...]
    station_shard_map: dict[str, tuple[str, ...]]
    coverage_ratio: float
    borrow_neighbor_data: bool
    reason: str

    def to_dict(self) -> dict[str, object]:
        return {
            "shift_id": self.shift_id,
            "shift_cutoff_ts_ms": self.shift_cutoff_ts_ms,
            "expected_stations": list(self.expected_stations),
            "reported_stations": list(self.reported_stations),
            "absent_stations": list(self.absent_stations),
            "in_scope_shards": list(self.in_scope_shards),
            "deferred_shards": list(self.deferred_shards),
            "station_shard_map": {k: list(v) for k, v in sorted(self.station_shard_map.items())},
            "coverage_ratio": self.coverage_ratio,
            "borrow_neighbor_data": self.borrow_neighbor_data,
            "reason": self.reason,
        }
