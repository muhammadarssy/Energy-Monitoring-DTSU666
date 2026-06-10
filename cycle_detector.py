"""Deteksi cycle berdasarkan lonjakan daya dari standby."""

import json
import logging
import threading
import time
from pathlib import Path

logger = logging.getLogger(__name__)

DEFAULT_CYCLE_CONFIG = {
    "standby_power": 200,
    "efficiency_error_pct": 10,
    "min_time_s": 1,
    "power_field": "Pt",
    "power_field_raw": "Pt_raw",
    "energy_import_field": "Energy Import",
    "energy_import_field_raw": "ImpEp_raw",
    "energy_export_field": "Energy Export",
    "energy_export_field_raw": "ExpEp_raw",
    "output_file": "cycles.json",
}


class CycleDetector:
    STATE_STANDBY = "standby"
    STATE_CANDIDATE = "candidate"
    STATE_ACTIVE = "active"

    def __init__(self, base_dir: str | Path, config: dict | None = None):
        self.base_dir = Path(base_dir)
        cfg = {**DEFAULT_CYCLE_CONFIG, **(config or {})}
        self.standby_power = float(cfg["standby_power"])
        self.efficiency_error_pct = float(cfg["efficiency_error_pct"])
        self.min_time_s = float(cfg["min_time_s"])
        self.power_field = cfg["power_field"]
        self.power_field_raw = cfg.get("power_field_raw") or f"{self.power_field}_raw"
        self.energy_import_field = cfg["energy_import_field"]
        self.energy_import_field_raw = cfg.get("energy_import_field_raw")
        self.energy_export_field = cfg["energy_export_field"]
        self.energy_export_field_raw = cfg.get("energy_export_field_raw")
        self.output_path = self.base_dir / cfg["output_file"]

        margin = self.standby_power * self.efficiency_error_pct / 100.0
        self.standby_low = self.standby_power - margin
        self.standby_high = self.standby_power + margin

        self._lock = threading.Lock()
        self._state = self.STATE_STANDBY
        self._candidate_start_ts: float | None = None
        self._cycle_start_ts: float | None = None
        self._start_energy_import: float | None = None
        self._start_energy_export: float | None = None
        self._start_energy_import_raw: float | None = None
        self._start_energy_export_raw: float | None = None
        self._peak_power: float | None = None
        self._peak_power_raw: float | None = None
        self._completed_cycles: list[dict] = []
        self._next_id = 1

        self._load_cycles()

    def _load_cycles(self) -> None:
        if not self.output_path.exists():
            return
        try:
            with open(self.output_path, encoding="utf-8") as f:
                data = json.load(f)
            cycles = data.get("cycles", [])
            if isinstance(cycles, list):
                self._completed_cycles = cycles
                if cycles:
                    self._next_id = max(c.get("id", 0) for c in cycles) + 1
        except (json.JSONDecodeError, OSError, ValueError) as exc:
            logger.warning("Gagal baca %s: %s", self.output_path, exc)

    def _save_cycles(self) -> None:
        payload = {
            "config": {
                "standby_power": self.standby_power,
                "efficiency_error_pct": self.efficiency_error_pct,
                "min_time_s": self.min_time_s,
                "standby_range": [self.standby_low, self.standby_high],
            },
            "cycles": self._completed_cycles,
        }
        with open(self.output_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)

    def reload_config(self, config: dict | None) -> None:
        with self._lock:
            cfg = {**DEFAULT_CYCLE_CONFIG, **(config or {})}
            self.standby_power = float(cfg["standby_power"])
            self.efficiency_error_pct = float(cfg["efficiency_error_pct"])
            self.min_time_s = float(cfg["min_time_s"])
            self.power_field = cfg["power_field"]
            self.power_field_raw = cfg.get("power_field_raw") or f"{self.power_field}_raw"
            self.energy_import_field = cfg["energy_import_field"]
            self.energy_import_field_raw = cfg.get("energy_import_field_raw")
            self.energy_export_field = cfg["energy_export_field"]
            self.energy_export_field_raw = cfg.get("energy_export_field_raw")
            new_output = self.base_dir / cfg["output_file"]
            if new_output != self.output_path:
                self.output_path = new_output
                self._load_cycles()
            margin = self.standby_power * self.efficiency_error_pct / 100.0
            self.standby_low = self.standby_power - margin
            self.standby_high = self.standby_power + margin

    def _is_standby(self, power: float) -> bool:
        return self.standby_low <= power <= self.standby_high

    def _is_above_standby(self, power: float) -> bool:
        return power > self.standby_high

    def _reset_to_standby(self) -> None:
        self._state = self.STATE_STANDBY
        self._candidate_start_ts = None
        self._cycle_start_ts = None
        self._start_energy_import = None
        self._start_energy_export = None
        self._start_energy_import_raw = None
        self._start_energy_export_raw = None
        self._peak_power = None
        self._peak_power_raw = None

    def _optional_float(self, values: dict[str, float | None], key: str | None) -> float | None:
        if not key:
            return None
        value = values.get(key)
        if value is None:
            return None
        return float(value)

    def _begin_candidate(
        self,
        ts: float,
        power: float,
        energy_import: float,
        energy_export: float,
        *,
        power_raw: float | None = None,
        energy_import_raw: float | None = None,
        energy_export_raw: float | None = None,
    ) -> None:
        self._state = self.STATE_CANDIDATE
        self._candidate_start_ts = ts
        self._start_energy_import = energy_import
        self._start_energy_export = energy_export
        self._start_energy_import_raw = energy_import_raw
        self._start_energy_export_raw = energy_export_raw
        self._peak_power = power
        self._peak_power_raw = power_raw
        logger.info(
            "Cycle candidate | power=%.2f W > standby_high=%.2f W",
            power,
            self.standby_high,
        )

    def _confirm_active(self, ts: float, power: float, *, power_raw: float | None = None) -> None:
        self._state = self.STATE_ACTIVE
        self._cycle_start_ts = self._candidate_start_ts or ts
        self._peak_power = max(self._peak_power or power, power)
        if power_raw is not None:
            self._peak_power_raw = max(self._peak_power_raw or power_raw, power_raw)
        logger.info(
            "Cycle aktif | mulai @ %s | power=%.2f W | min_time=%.1fs terpenuhi",
            time.strftime("%H:%M:%S", time.localtime(self._cycle_start_ts)),
            power,
            self.min_time_s,
        )

    def _finalize_cycle(
        self,
        ts: float,
        energy_import: float,
        energy_export: float,
        *,
        energy_import_raw: float | None = None,
        energy_export_raw: float | None = None,
    ) -> dict | None:
        if self._cycle_start_ts is None:
            self._reset_to_standby()
            return None

        duration_s = ts - self._cycle_start_ts
        import_used = energy_import - (self._start_energy_import or energy_import)
        export_used = energy_export - (self._start_energy_export or energy_export)

        record = {
            "id": self._next_id,
            "start_ts": self._cycle_start_ts,
            "end_ts": ts,
            "duration_s": round(duration_s, 3),
            "energy_import_kwh": round(max(0.0, import_used), 6),
            "energy_export_kwh": round(max(0.0, export_used), 6),
            "peak_power_w": round(self._peak_power or 0.0, 2),
            "standby_power": self.standby_power,
        }
        if (
            energy_import_raw is not None
            and self._start_energy_import_raw is not None
        ):
            import_used_raw = energy_import_raw - self._start_energy_import_raw
            record["energy_import_kwh_raw"] = round(max(0.0, import_used_raw), 6)
        if (
            energy_export_raw is not None
            and self._start_energy_export_raw is not None
        ):
            export_used_raw = energy_export_raw - self._start_energy_export_raw
            record["energy_export_kwh_raw"] = round(max(0.0, export_used_raw), 6)
        if self._peak_power_raw is not None:
            record["peak_power_w_raw"] = round(self._peak_power_raw, 2)
        self._next_id += 1
        self._completed_cycles.append(record)
        self._save_cycles()
        logger.info(
            "Cycle selesai #%d | durasi=%.1fs | import=%.6f kWh | export=%.6f kWh",
            record["id"],
            record["duration_s"],
            record["energy_import_kwh"],
            record["energy_export_kwh"],
        )
        self._reset_to_standby()
        return record

    def update(self, ts: float, values: dict[str, float | None]) -> dict | None:
        """
        Proses satu sampel polling.

        Returns dict cycle yang baru selesai, atau None.
        """
        power = values.get(self.power_field)
        energy_import = values.get(self.energy_import_field)
        energy_export = values.get(self.energy_export_field)

        if power is None or energy_import is None or energy_export is None:
            return None

        power = float(power)
        energy_import = float(energy_import)
        energy_export = float(energy_export)
        power_raw = self._optional_float(values, self.power_field_raw)
        energy_import_raw = self._optional_float(values, self.energy_import_field_raw)
        energy_export_raw = self._optional_float(values, self.energy_export_field_raw)

        with self._lock:
            completed = None

            if self._state == self.STATE_STANDBY:
                if self._is_above_standby(power):
                    self._begin_candidate(
                        ts,
                        power,
                        energy_import,
                        energy_export,
                        power_raw=power_raw,
                        energy_import_raw=energy_import_raw,
                        energy_export_raw=energy_export_raw,
                    )

            elif self._state == self.STATE_CANDIDATE:
                if self._is_standby(power):
                    elapsed = ts - (self._candidate_start_ts or ts)
                    logger.info(
                        "Cycle dibatalkan (noise) | kembali standby dalam %.2fs < %.1fs",
                        elapsed,
                        self.min_time_s,
                    )
                    self._reset_to_standby()
                elif self._is_above_standby(power):
                    self._peak_power = max(self._peak_power or power, power)
                    if power_raw is not None:
                        self._peak_power_raw = max(
                            self._peak_power_raw or power_raw,
                            power_raw,
                        )
                    elapsed = ts - (self._candidate_start_ts or ts)
                    if elapsed >= self.min_time_s:
                        self._confirm_active(ts, power, power_raw=power_raw)

            elif self._state == self.STATE_ACTIVE:
                if self._is_standby(power):
                    completed = self._finalize_cycle(
                        ts,
                        energy_import,
                        energy_export,
                        energy_import_raw=energy_import_raw,
                        energy_export_raw=energy_export_raw,
                    )
                elif self._is_above_standby(power):
                    self._peak_power = max(self._peak_power or power, power)
                    if power_raw is not None:
                        self._peak_power_raw = max(
                            self._peak_power_raw or power_raw,
                            power_raw,
                        )

            return completed

    def get_status(self) -> dict:
        with self._lock:
            active = None
            if self._state == self.STATE_ACTIVE and self._cycle_start_ts is not None:
                active = {
                    "start_ts": self._cycle_start_ts,
                    "elapsed_s": round(time.time() - self._cycle_start_ts, 3),
                    "peak_power_w": self._peak_power,
                }
            elif self._state == self.STATE_CANDIDATE and self._candidate_start_ts is not None:
                active = {
                    "candidate": True,
                    "start_ts": self._candidate_start_ts,
                    "elapsed_s": round(time.time() - self._candidate_start_ts, 3),
                    "peak_power_w": self._peak_power,
                }

            return {
                "state": self._state,
                "standby_power": self.standby_power,
                "standby_range": [self.standby_low, self.standby_high],
                "min_time_s": self.min_time_s,
                "active_cycle": active,
                "total_cycles": len(self._completed_cycles),
                "last_cycle": self._completed_cycles[-1] if self._completed_cycles else None,
                "output_file": str(self.output_path),
            }

    def get_cycles(self) -> list[dict]:
        with self._lock:
            return list(self._completed_cycles)
