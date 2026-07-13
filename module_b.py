
import asyncio
import module_a

async def my_scan():
    print('NEW scan_signals')

module_a.scan_signals = my_scan

asyncio.run(module_a.main())
