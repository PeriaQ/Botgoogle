import sys

def transform(file_path):
    with open(file_path, 'r') as f:
        lines = f.readlines()
        
    start_idx = -1
    end_idx = -1
    for i, line in enumerate(lines):
        if "for symbol, pos in open_positions:" in line:
            start_idx = i
        if "level = logger.warning if mismatches" in line:
            end_idx = i
            break
            
    print(f"Found loop from {start_idx} to {end_idx}")
    
    if start_idx == -1 or end_idx == -1:
        print("Could not find loop bounds!")
        return

    # Extract lines
    prefix = lines[:start_idx+1]
    # line at start_idx + 1 is `                if pos.get("_closing"):`
    # line at start_idx + 2 is `                    continue`
    loop_body_start = start_idx + 3
    
    new_header = [
        '                if pos.get("_closing"):\n',
        '                    continue\n',
        '                async with _engine.base.symbol_locks[symbol]:\n',
        '                    if not _engine.has_position(symbol):\n',
        '                        continue\n',
        '                    pos = _engine.get_position(symbol)\n',
        '                    if pos.get("_closing"):\n',
        '                        continue\n'
    ]
    
    new_body = []
    for line in lines[loop_body_start:end_idx]:
        if line.strip() == "":
            new_body.append(line)
        else:
            new_body.append("    " + line)
            
    suffix = lines[end_idx:]
    
    with open(file_path, 'w') as f:
        f.writelines(prefix)
        f.writelines(new_header)
        f.writelines(new_body)
        f.writelines(suffix)
        
    print("Done transforming")

transform("/home/vpiro/bot/trading_bot_v9_amr.py")
