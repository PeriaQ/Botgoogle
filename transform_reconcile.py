import sys

def transform(file_path):
    with open(file_path, 'r') as f:
        lines = f.readlines()
        
    # First loop: for sym in list(positions.keys()):
    loop1_start = -1
    loop1_end = -1
    for i, line in enumerate(lines):
        if "for sym in list(positions.keys()):" in line:
            loop1_start = i
            break
            
    for i in range(loop1_start + 1, len(lines)):
        if "    # Обратная проверка:" in lines[i] or "for sym, parsed_row in real.items():" in lines[i]:
            loop1_end = i
            break

    print(f"Loop 1: {loop1_start} to {loop1_end}")
    
    # Second loop: for sym, parsed_row in real.items():
    loop2_start = -1
    loop2_end = -1
    for i in range(loop1_end, len(lines)):
        if "for sym, parsed_row in real.items():" in lines[i]:
            loop2_start = i
            break
            
    for i in range(loop2_start + 1, len(lines)):
        if "    if ghosts or restored:" in lines[i]:
            loop2_end = i
            break
            
    print(f"Loop 2: {loop2_start} to {loop2_end}")

    if loop1_start == -1 or loop2_start == -1:
        print("Loops not found!")
        return

    # Transform Loop 1
    new_loop1 = []
    new_loop1.append(lines[loop1_start])
    new_loop1.append('        async with symbol_locks[sym]:\n')
    new_loop1.append('            if sym not in positions:\n')
    new_loop1.append('                continue  # Guard against deletion while waiting for lock\n')
    for line in lines[loop1_start+1:loop1_end]:
        if line.strip() == "":
            new_loop1.append(line)
        elif line.startswith("    #"):
            new_loop1.append(line)
        else:
            new_loop1.append("    " + line)
            
    # Transform Loop 2
    new_loop2 = []
    new_loop2.append(lines[loop2_start])
    new_loop2.append('        async with symbol_locks[sym]:\n')
    for line in lines[loop2_start+1:loop2_end]:
        if line.strip() == "":
            new_loop2.append(line)
        elif line.startswith("    #"):
            new_loop2.append(line)
        else:
            new_loop2.append("    " + line)
            
    with open(file_path, 'w') as f:
        f.writelines(lines[:loop1_start])
        f.writelines(new_loop1)
        f.writelines(lines[loop1_end:loop2_start])
        f.writelines(new_loop2)
        f.writelines(lines[loop2_end:])
        
    print("Transformation done!")

transform("/home/vpiro/bot/trading_bot_v8_3.py")
