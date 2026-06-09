import asyncio
import struct
from pymodbus.client import AsyncModbusSerialClient

PORT = "/dev/ttyACM1"   # Windows: "COM3"
BAUDRATE = 9600
SLAVE_ID = 2

ADDRESS = 8210
COUNT = 2
POLL_INTERVAL = 0.5


def decode_float_abcd(registers):
    r0, r1 = registers
    raw = struct.pack(">HH", r0, r1)
    return struct.unpack(">f", raw)[0]


async def main():
    client = AsyncModbusSerialClient(
        port=PORT,
        baudrate=BAUDRATE,
        bytesize=8,
        parity="N",
        stopbits=1,
        timeout=1,
    )

    await client.connect()

    if not client.connected:
        print("Gagal konek ke Modbus")
        return

    print("Modbus connected")

    try:
        while True:
            result = await client.read_holding_registers(
                address=ADDRESS,
                count=COUNT,
                slave=SLAVE_ID,
            )

            if result.isError():
                print("Read error:", result)
            else:
                value = decode_float_abcd(result.registers)
                print(f"Address {ADDRESS} | Raw: {result.registers} | Value: {value}")

            await asyncio.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        print("Stop polling")

    finally:
        client.close()


if __name__ == "__main__":
    asyncio.run(main())
