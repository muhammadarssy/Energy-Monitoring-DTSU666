import asyncio
import random
from datetime import datetime

from pymodbus.server import StartAsyncSerialServer
from pymodbus.datastore import (
    ModbusSlaveContext,
    ModbusServerContext,
    ModbusSequentialDataBlock,
)

SLAVE_ID = 1
PORT = "/tmp/modbus_slave"

# install versi stabil:
# pip install pymodbus==3.6.9 pyserial

from modbus_codec import float_to_inverse_abcd


def signed_int(value):
    if value < 0:
        value = 65536 + value
    return value & 0xFFFF


store = ModbusSlaveContext(
    hr=ModbusSequentialDataBlock(0, [0] * 0x5000)
)

context = ModbusServerContext(
    slaves={SLAVE_ID: store},
    single=False
)


def set_int(addr, value):
    store.setValues(3, addr, [signed_int(value)])


def set_float(addr, value):
    store.setValues(3, addr, float_to_inverse_abcd(value))


async def update_data():
    energy_import = 1200.0
    energy_export = 20.0
    q1 = 100.0
    q2 = 10.0
    q3 = 5.0
    q4 = 7.0

    while True:
        now = datetime.now()

        # =========================
        # Keyboard / config register
        # =========================
        set_int(0x0000, 100)       # REV version
        set_int(0x0001, 701)       # UCode password
        set_int(0x0002, 0)         # ClrE
        set_int(0x0003, 0)         # net: 0=3P4W, 1=3P3W
        set_int(0x0004, 0)         # reserved
        set_int(0x0005, 0)         # reserved
        set_int(0x0006, 1)         # IrAt CT ratio
        set_int(0x0007, 10)        # UrAt PT ratio, note PT=1 => UrAt=10
        set_int(0x000B, 666)       # Meter type
        set_int(0x002C, 1)         # Protocol
        set_int(0x002D, SLAVE_ID)  # Addr
        set_int(0x002E, 9600)      # bAud
        set_int(0x002F, now.second)
        set_int(0x0030, now.minute)
        set_int(0x0031, now.hour)
        set_int(0x0032, now.day)
        set_int(0x0033, now.month)
        set_int(0x0034, now.year)

        # =========================
        # Simulasi data listrik
        # =========================
        ua = random.uniform(219.0, 231.0)
        ub = random.uniform(219.0, 231.0)
        uc = random.uniform(219.0, 231.0)

        uab = random.uniform(378.0, 405.0)
        ubc = random.uniform(378.0, 405.0)
        uca = random.uniform(378.0, 405.0)

        ia = random.uniform(1.0, 8.0)
        ib = random.uniform(1.0, 8.0)
        ic = random.uniform(1.0, 8.0)

        pa = ua * ia * random.uniform(0.85, 0.98)
        pb = ub * ib * random.uniform(0.85, 0.98)
        pc = uc * ic * random.uniform(0.85, 0.98)
        pt = pa + pb + pc

        qa = pa * 0.25
        qb = pb * 0.25
        qc = pc * 0.25
        qt = qa + qb + qc

        pfa = random.uniform(0.85, 0.99)
        pfb = random.uniform(0.85, 0.99)
        pfc = random.uniform(0.85, 0.99)
        pft = (pfa + pfb + pfc) / 3

        freq = random.uniform(49.80, 50.20)

        # =========================
        # Electric quantity secondary side
        # Address sesuai manual
        # =========================
        set_float(0x2000, uab)   # Uab
        set_float(0x2002, ubc)   # Ubc
        set_float(0x2004, uca)   # Uca

        set_float(0x2006, ua)    # Ua
        set_float(0x2008, ub)    # Ub
        set_float(0x200A, uc)    # Uc

        set_float(0x200C, ia)    # Ia
        set_float(0x200E, ib)    # Ib
        set_float(0x2010, ic)    # Ic

        set_float(0x2012, pt)    # Pt
        set_float(0x2014, pa)    # Pa
        set_float(0x2016, pb)    # Pb
        set_float(0x2018, pc)    # Pc

        set_float(0x201A, qt)    # Qt
        set_float(0x201C, qa)    # Qa
        set_float(0x201E, qb)    # Qb
        set_float(0x2020, qc)    # Qc

        set_float(0x202A, pft)   # PFt
        set_float(0x202C, pfa)   # PFa
        set_float(0x202E, pfb)   # PFb
        set_float(0x2030, pfc)   # PFc

        set_float(0x2044, freq)  # Freq
        set_float(0x2050, pt)    # DmPt demand

        # =========================
        # Energy register
        # =========================
        energy_import += pt / 3600000
        energy_export += random.uniform(0.001, 0.005)
        q1 += qt / 3600000
        q2 += random.uniform(0.001, 0.003)
        q3 += random.uniform(0.001, 0.003)
        q4 += random.uniform(0.001, 0.003)

        set_float(0x401E, energy_import)  # ImpEp
        set_float(0x4020, 0)              # reserved
        set_float(0x4022, 0)              # reserved
        set_float(0x4024, 0)              # reserved
        set_float(0x4026, 0)              # reserved
        set_float(0x4028, energy_export)  # ExpEp
        set_float(0x402A, 0)
        set_float(0x402C, 0)
        set_float(0x402E, 0)
        set_float(0x4030, 0)

        set_float(0x4032, q1)             # Q1Eq
        set_float(0x4034, 0)
        set_float(0x4036, 0)
        set_float(0x4038, 0)
        set_float(0x403A, 0)

        set_float(0x403C, q2)             # Q2Eq
        set_float(0x403E, 0)
        set_float(0x4040, 0)
        set_float(0x4042, 0)
        set_float(0x4044, 0)

        set_float(0x4046, q3)             # Q3Eq
        set_float(0x4048, 0)
        set_float(0x404A, 0)
        set_float(0x404C, 0)
        set_float(0x404E, 0)

        set_float(0x4050, q4)             # Q4Eq
        set_float(0x4052, 0)
        set_float(0x4054, 0)
        set_float(0x4056, 0)
        set_float(0x4058, 0)

        print(f"Mock DTSU666 | Ua={ua:.1f}V Ia={ia:.2f}A Pt={pt:.1f}W F={freq:.2f}Hz")

        await asyncio.sleep(1)


async def main():
    asyncio.create_task(update_data())

    await StartAsyncSerialServer(
        context=context,
        port=PORT,
        baudrate=9600,
        bytesize=8,
        parity="N",
        stopbits=2,
        timeout=1,
    )


if __name__ == "__main__":
    asyncio.run(main())