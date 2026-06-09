import json
import logging
import re
from pathlib import Path

from flask import Flask, jsonify, render_template

from modbus_sniffer import ModbusSniffer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)

BASE_DIR = Path(__file__).resolve().parent
MAPPING_PATH = BASE_DIR / "mapping.json"

app = Flask(__name__)
sniffer = ModbusSniffer(
    mapping_path=MAPPING_PATH,
    poll_interval_s=0.5,
    history_len=120,
)


def build_dashboard_context(mapping: dict) -> dict:
    formulas = mapping.get("formula", {})
    addresses = mapping.get("address", {})
    formula_keys = list(formulas.keys())

    address_names = {m["name"] for m in addresses.values()}
    formula_vars: set[str] = set()
    for spec in formulas.values():
        rumus = spec.get("rumus", "")
        for var in address_names:
            if re.search(rf"\b{re.escape(var)}\b", rumus):
                formula_vars.add(var)

    card_primary = formula_keys
    card_config = [
        m["name"]
        for m in addresses.values()
        if m.get("type", "int") == "int" and m["name"] in formula_vars
    ]
    card_raw = [
        f"{m['name']}_raw"
        for m in addresses.values()
        if m["name"] in formula_vars
        and m.get("type") in ("float", "float_inverse")
    ]

    chart_power = [k for k in formula_keys if formulas[k].get("unit", "").upper() == "W"]
    chart_energy = [
        k for k in formula_keys if "WH" in formulas[k].get("unit", "").upper()
    ]
    other_charts = [k for k in formula_keys if k not in chart_power and k not in chart_energy]
    chart_groups = []
    if chart_power:
        chart_groups.append({"title": "Daya (W)", "keys": chart_power})
    if chart_energy:
        chart_groups.append({"title": "Energi (kWh)", "keys": chart_energy})
    for key in other_charts:
        chart_groups.append({"title": key, "keys": [key]})

    if not chart_groups:
        fallback = [m["name"] for m in addresses.values()]
        chart_groups = [{"title": "Register", "keys": fallback}]

    return {
        "card_primary": card_primary,
        "card_config": card_config,
        "card_raw": card_raw,
        "chart_groups": chart_groups,
        "cycle_config": mapping.get("cycle", {}),
    }


@app.route("/")
def index():
    with open(MAPPING_PATH, encoding="utf-8") as f:
        mapping = json.load(f)
    ctx = build_dashboard_context(mapping)
    return render_template(
        "dashboard.html",
        poll_ms=int(sniffer.poll_interval_s * 1000),
        **ctx,
    )


@app.route("/api/state")
def api_state():
    return jsonify(sniffer.get_state())


@app.route("/api/cycles")
def api_cycles():
    return jsonify({"cycles": sniffer.get_cycles()})


if __name__ == "__main__":
    log = logging.getLogger(__name__)
    sniffer.start()
    try:
        app.run(host="0.0.0.0", port=5050, debug=False, threaded=True)
    except KeyboardInterrupt:
        log.info("Ctrl+C diterima")
    finally:
        log.info("Shutdown: hentikan polling, selesaikan queue DB...")
        sniffer.stop(drain_db=True)
        log.info("Selesai")
