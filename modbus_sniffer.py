import json
import logging
import threading
import time
from collections import deque
from pathlib import Path

from pymodbus.client import ModbusSerialClient
from pymodbus.exceptions import ModbusException

from cycle_detector import CycleDetector
from db_writer import PostgresWriter
from modbus_codec import (
    FLOAT_INVERSE_TYPES,
    decode_float_abcd,
    encode_float_abcd,
    regs_abcd_hex,
)

logger = logging.getLogger(__name__)

DEFAULT_SLAVE_ID = 2
DEFAULT_POLL_INTERVAL_S = 0.5
DEFAULT_HISTORY_LEN = 120


def parse_hex_addr(addr_str: str) -> int:
    return int(addr_str, 16)


def reg_to_signed_int(value: int) -> int:
    if value > 32767:
        return value - 65536
    return value


def is_float_inverse(reg_type: str) -> bool:
    return reg_type in FLOAT_INVERSE_TYPES


class ModbusSniffer:
    def __init__(
        self,
        mapping_path: str | Path,
        slave_id: int = DEFAULT_SLAVE_ID,
        poll_interval_s: float = DEFAULT_POLL_INTERVAL_S,
        history_len: int = DEFAULT_HISTORY_LEN,
    ):
        self.mapping_path = Path(mapping_path)
        self.slave_id = slave_id
        self.poll_interval_s = poll_interval_s
        self.history_len = history_len

        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._client: ModbusSerialClient | None = None

        self.latest: dict = {}
        self.history: deque = deque(maxlen=history_len)
        self.connected = False
        self.last_error: str | None = None

        self._mapping: dict = {}
        self._mapping_mtime: float = 0.0
        self._reload_mapping()
        self._cycle_detector = CycleDetector(
            base_dir=self.mapping_path.parent,
            config=self._mapping.get("cycle"),
        )
        self._db_writer = PostgresWriter(config=self._mapping.get("postgres"))
        self._db_writer.start()

    def _reload_mapping(self) -> None:
        with open(self.mapping_path, encoding="utf-8") as f:
            self._mapping = json.load(f)
        self._mapping_mtime = self.mapping_path.stat().st_mtime

    def _maybe_reload_mapping(self) -> None:
        try:
            mtime = self.mapping_path.stat().st_mtime
        except OSError:
            return
        if mtime != self._mapping_mtime:
            self._reload_mapping()
            self._cycle_detector.reload_config(self._mapping.get("cycle"))
            self._db_writer.reload_config(self._mapping.get("postgres"))
            logger.info("mapping.json di-reload")

    def _parity_char(self, parity: str) -> str:
        return parity if parity in ("E", "O", "N") else "N"

    def _build_client(self) -> ModbusSerialClient:
        cfg = self._mapping["config"]
        return ModbusSerialClient(
            port=cfg["port"],
            baudrate=cfg["baudrate"],
            bytesize=cfg.get("bytesize", 8),
            parity=self._parity_char(cfg.get("parity", "N")),
            stopbits=cfg.get("stopbits", 1),
            timeout=cfg.get("timeout", 1),
        )

    def _read_register(self, addr: int, reg_type: str, *, return_regs: bool = False):
        if not is_float_inverse(reg_type) and reg_type != "int":
            raise ModbusException(f"Tipe register tidak didukung: {reg_type}")

        count = 2 if is_float_inverse(reg_type) else 1
        if not self._client:
            raise ModbusException("Client belum terhubung")

        result = self._client.read_holding_registers(
            address=addr, count=count, slave=self.slave_id
        )
        if result.isError():
            raise ModbusException(str(result))

        if is_float_inverse(reg_type):
            regs = result.registers
            value = decode_float_abcd(regs)
            if return_regs:
                return value, regs
            return value
        value = reg_to_signed_int(result.registers[0])
        if return_regs:
            return value, result.registers
        return value

    def _log_pt_pipeline(
        self,
        addr_str: str,
        addr: int,
        regs: list[int],
        pt_raw: float,
        raw_values: dict,
        pt_computed: float | None,
        rumus: str,
    ) -> None:
        ur_at = raw_values.get("UrAt")
        ir_at = raw_values.get("IrAt")
        scale = None
        if ur_at is not None and ir_at is not None:
            scale = (ur_at * 0.1) * (ir_at * 0.1)

        verify = decode_float_abcd(encode_float_abcd(pt_raw))
        logger.info(
            "Pt debug | addr=%s (%d) slave=%s | abcd_regs %s",
            addr_str,
            addr,
            self.slave_id,
            regs_abcd_hex(regs),
        )
        logger.info(
            "Pt decode | float_abcd=%.6f W | roundtrip_ok=%s",
            pt_raw,
            abs(verify - pt_raw) < 1e-3,
        )
        logger.info(
            "Pt ratio  | IrAt=%s UrAt=%s | scale=(UrAt*0.1)*(IrAt*0.1)=%s",
            ir_at,
            ur_at,
            f"{scale:.6f}" if scale is not None else "n/a",
        )
        logger.info(
            "Pt rumus  | '%s' => Pt_computed=%s (Pt_register=%.6f W secondary)",
            rumus,
            f"{pt_computed:.6f}" if pt_computed is not None else "ERROR",
            pt_raw,
        )

    def _apply_formulas(self, values: dict) -> dict:
        formulas = self._mapping.get("formula", {})
        computed = {}
        for name, spec in formulas.items():
            rumus = spec.get("rumus", "")
            try:
                computed[name] = float(eval(rumus, {"__builtins__": {}}, values))
            except Exception as exc:
                computed[name] = None
                self.last_error = f"Formula {name}: {exc}"
        return computed

    def _poll_once(self) -> None:
        addresses = self._mapping.get("address", {})
        formulas = self._mapping.get("formula", {})
        raw_values: dict[str, float | int] = {}
        fields: dict[str, dict] = {}
        pt_log_ctx: dict | None = None

        for addr_str, meta in addresses.items():
            addr = parse_hex_addr(addr_str)
            name = meta["name"]
            reg_type = meta.get("type", "int")
            try:
                if name == "Pt" and is_float_inverse(reg_type):
                    value, regs = self._read_register(addr, reg_type, return_regs=True)
                    pt_log_ctx = {"addr_str": addr_str, "addr": addr, "regs": regs}
                else:
                    value = self._read_register(addr, reg_type)
                raw_values[name] = value
                fields[name] = {
                    "value": value,
                    "unit": meta.get("unit", ""),
                    "description": meta.get("description", name),
                    "address": addr_str,
                    "ok": True,
                    "raw": True,
                }
            except Exception as exc:
                fields[name] = {
                    "value": None,
                    "unit": meta.get("unit", ""),
                    "description": meta.get("description", name),
                    "address": addr_str,
                    "ok": False,
                    "error": str(exc),
                }
                if is_float_inverse(reg_type):
                    logger.warning("%s read gagal @ %s: %s", name, addr_str, exc)

        computed = self._apply_formulas(raw_values)
        formula_keys = set(formulas.keys())
        for name, val in computed.items():
            spec = formulas.get(name, {})
            if name == "Pt" and pt_log_ctx and "Pt" in raw_values:
                self._log_pt_pipeline(
                    pt_log_ctx["addr_str"],
                    pt_log_ctx["addr"],
                    pt_log_ctx["regs"],
                    float(raw_values["Pt"]),
                    raw_values,
                    val,
                    spec.get("rumus", ""),
                )
            # Simpan nilai register mentah terpisah dari hasil rumus
            if name in fields and fields[name].get("raw"):
                raw_field = dict(fields[name])
                raw_field["description"] = f"{raw_field.get('description', name)} (register)"
                fields[f"{name}_raw"] = raw_field
            fields[name] = {
                "value": val,
                "unit": spec.get("unit", ""),
                "description": spec.get("description", name),
                "computed": True,
                "ok": val is not None,
            }

        address_names = {m["name"] for m in addresses.values()}
        formula_vars: set[str] = set()
        for spec in formulas.values():
            rumus = spec.get("rumus", "")
            for var in address_names:
                if var in rumus:
                    formula_vars.add(var)

        for name, field in list(fields.items()):
            if not field.get("raw") or name in formula_keys:
                continue
            if f"{name}_raw" in fields or name not in formula_vars:
                continue
            meta = next((m for m in addresses.values() if m["name"] == name), None)
            if not meta or not is_float_inverse(meta.get("type", "int")):
                continue
            secondary = dict(field)
            secondary["description"] = f"{secondary.get('description', name)} (register)"
            secondary["secondary"] = True
            fields[f"{name}_raw"] = secondary
            del fields[name]

        snapshot_ts = time.time()
        chart_values = {
            k: v["value"]
            for k, v in fields.items()
            if v.get("ok") and v["value"] is not None
        }
        completed_cycle = self._cycle_detector.update(snapshot_ts, chart_values)

        snapshot = {
            "ts": snapshot_ts,
            "fields": fields,
            "connected": self.connected,
            "error": self.last_error,
            "cycle": self._cycle_detector.get_status(),
            "last_completed_cycle": completed_cycle,
        }

        self._db_writer.enqueue(
            {
                "ts": snapshot_ts,
                "connected": self.connected,
                "values": chart_values,
            }
        )

        with self._lock:
            self.latest = snapshot
            self.history.append({"ts": snapshot_ts, "values": chart_values})

    def _run_loop(self) -> None:
        while not self._stop.is_set():
            self._maybe_reload_mapping()
            try:
                if not self._client or not self._client.connected:
                    if self._client:
                        self._client.close()
                    self._client = self._build_client()
                    self.connected = self._client.connect()
                    if not self.connected:
                        self.last_error = f"Gagal buka port {self._mapping['config']['port']}"
                if self.connected:
                    self._poll_once()
                    self.last_error = None
            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)
                if self._client:
                    self._client.close()
                    self._client = None

            self._stop.wait(self.poll_interval_s)

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self, drain_db: bool = True, db_timeout: float = 60) -> None:
        logger.info("Menghentikan polling Modbus...")
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
            if self._thread.is_alive():
                logger.warning("Thread polling belum berhenti dalam 5 detik")
        if self._client:
            self._client.close()
            self._client = None
        self.connected = False

        if drain_db:
            self._db_writer.stop(drain=True, timeout=db_timeout)
        else:
            self._db_writer.stop(drain=False)

    def get_cycles(self) -> list[dict]:
        return self._cycle_detector.get_cycles()

    def get_state(self) -> dict:
        with self._lock:
            return {
                "latest": self.latest,
                "history": list(self.history),
                "poll_interval_s": self.poll_interval_s,
                "history_len": self.history_len,
                "mapping_path": str(self.mapping_path),
                "cycles": self._cycle_detector.get_cycles(),
                "cycle_status": self._cycle_detector.get_status(),
                "db_status": self._db_writer.get_status(),
            }
