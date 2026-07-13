import sys

# module_a.py
with open("module_a.py", "w") as f:
    f.write("""
import asyncio
async def scan_signals():
    print("Original scan_signals")

async def main():
    await scan_signals()
""")

# module_b.py
with open("module_b.py", "w") as f:
    f.write("""
import asyncio
import module_a

async def my_scan():
    print("NEW scan_signals")

module_a.scan_signals = my_scan

asyncio.run(module_a.main())
""")

python3 module_b.py
