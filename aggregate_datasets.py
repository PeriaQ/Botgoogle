import json
import glob
import os
from pathlib import Path

def main():
    base_dir = Path('/home/vpiro/bot')
    pattern = str(base_dir / 'training_dataset*.jsonl*')
    files = glob.glob(pattern)
    print(f"Найдено датасетов и бэкапов: {len(files)}")

    recs = {}
    skipped = 0
    errors = 0

    for f in files:
        if 'golden' in f:
            continue
            
        try:
            with open(f, 'r', encoding='utf-8', errors='ignore') as file:
                for line in file:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        r = json.loads(line)
                        # Берем только реальные исполненные сделки с исходом
                        if r.get('outcome') in ('WIN', 'LOSS') and r.get('type', 'executed') == 'executed':
                            # Формируем уникальный ключ
                            key = r.get('id')
                            if not key:
                                key = f"{r.get('ts')}_{r.get('symbol')}"
                            recs[key] = r
                        else:
                            skipped += 1
                    except Exception:
                        errors += 1
        except Exception as e:
            print(f"Ошибка чтения {f}: {e}")

    golden_path = base_dir / 'training_dataset.golden.jsonl'
    
    # Сортируем по времени перед сохранением
    sorted_recs = sorted(recs.values(), key=lambda x: x.get('ts', 0))
    
    with open(golden_path, 'w', encoding='utf-8') as out_f:
        for r in sorted_recs:
            out_f.write(json.dumps(r) + '\n')

    print(f"--- РЕЗУЛЬТАТЫ ---")
    print(f"Успешно извлечено и дедуплицировано сделок: {len(sorted_recs)}")
    print(f"Пропущено (near/blocked/unknown outcome): {skipped}")
    print(f"Ошибок парсинга JSON: {errors}")
    print(f"Сохранено в: {golden_path}")

if __name__ == '__main__':
    main()
