"""Codec float Modbus DTSU666: Inverse(AB CD) => register [CD, AB]."""

import struct

FLOAT_INVERSE_TYPES = frozenset({"float_inverse", "float"})


def decode_float_abcd(regs: list[int]) -> float:
    """Baca 2 register [AB, CD] => float big-endian (ABCD)."""
    if len(regs) < 2:
        raise ValueError(f"Butuh 2 register, dapat {len(regs)}")
    r0, r1 = regs[0], regs[1]
    raw = struct.pack(">HH", r0, r1)
    return struct.unpack(">f", raw)[0]


def encode_float_abcd(value: float) -> list[int]:
    """Float ABCD normal: AB = high word, CD = low word."""
    raw = struct.pack(">f", float(value))
    ab = int.from_bytes(raw[0:2], "big")
    cd = int.from_bytes(raw[2:4], "big")
    return [ab, cd]


def float_to_inverse_abcd(value: float) -> list[int]:
    """
    Float ABCD normal: AB = high word, CD = low word.
    Inverse(AB CD) => tulis ke register sebagai [CD, AB].
    """
    raw = struct.pack(">f", float(value))
    ab = int.from_bytes(raw[0:2], "big")
    cd = int.from_bytes(raw[2:4], "big")
    return [cd, ab]


def inverse_abcd_to_float(regs: list[int]) -> float:
    """Baca 2 register [CD, AB] => float big-endian."""
    if len(regs) < 2:
        raise ValueError(f"Butuh 2 register, dapat {len(regs)}")
    cd, ab = regs[0], regs[1]
    raw = ab.to_bytes(2, "big") + cd.to_bytes(2, "big")
    return struct.unpack(">f", raw)[0]


def regs_abcd_hex(regs: list[int]) -> str:
    return f"AB={regs[0]:#06x} CD={regs[1]:#06x}" if len(regs) >= 2 else str(regs)


def regs_inverse_hex(regs: list[int]) -> str:
    return f"CD={regs[0]:#06x} AB={regs[1]:#06x}" if len(regs) >= 2 else str(regs)
