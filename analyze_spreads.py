"""
Анализ собранных данных по спредам
===================================
Запускать после накопления данных (минимум 2-3 часа работы сканера)

Запуск:
    python analyze_spreads.py
    python analyze_spreads.py --min-samples 10
    python analyze_spreads.py --max-spread 5.0   # только реальные расхождения до 5%
"""

import sqlite3
import argparse

DB_PATH = "spreads.db"

# Спреды выше этого порога — почти гарантированно мусор (разные токены, разные контракты)
DEFAULT_MAX_SPREAD_PCT = 5.0   # %
# Минимальный спред для торговли (после комиссий ~0.1% x2 + слиппейдж)
DEFAULT_MIN_SPREAD_PCT = 0.5   # %


def analyze(min_samples: int = 3, max_spread_pct: float = DEFAULT_MAX_SPREAD_PCT,
            min_spread_pct: float = DEFAULT_MIN_SPREAD_PCT):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    print("\n" + "=" * 65)
    print("DEX/CEX SPREAD ANALYSIS")
    print(f"Фильтр спреда: {min_spread_pct}% – {max_spread_pct}%  |  мин. сэмплов: {min_samples}")
    print("=" * 65)

    # ── Общая статистика ────────────────────────────────────────
    cur.execute("SELECT COUNT(*), MIN(ts), MAX(ts) FROM spreads")
    total, ts_min, ts_max = cur.fetchone()
    if not total:
        print("Нет данных. Запусти сканер и подожди накопления.")
        return

    duration_h = (ts_max - ts_min) / 3600

    cur.execute("SELECT COUNT(*) FROM spreads WHERE ABS(spread_pct)*100 BETWEEN ? AND ?",
                (min_spread_pct, max_spread_pct))
    clean_total = cur.fetchone()[0]

    cur.execute("SELECT COUNT(*) FROM spreads WHERE ABS(spread_pct)*100 > ?", (max_spread_pct,))
    filtered_out = cur.fetchone()[0]

    print(f"\nВсего событий    : {total}")
    print(f"Период           : {duration_h:.1f} часов")
    print(f"Чистых ({min_spread_pct}–{max_spread_pct}%): {clean_total}  "
          f"(отфильтровано мусора: {filtered_out} = {filtered_out/total*100:.0f}%)")

    # ── 1. Топ пар по частоте (только чистые спреды) ────────────
    print(f"\n── Топ пар по количеству спредов [{min_spread_pct}–{max_spread_pct}%] ──────────")
    cur.execute("""
        SELECT symbol, COUNT(*) as cnt,
               AVG(ABS(spread_pct))*100 as avg_spread,
               MAX(ABS(spread_pct))*100 as max_spread,
               AVG(liquidity_usd) as avg_liq,
               chain, dex_name
        FROM spreads
        WHERE ABS(spread_pct)*100 BETWEEN ? AND ?
        GROUP BY symbol
        HAVING cnt >= ?
        ORDER BY cnt DESC
        LIMIT 20
    """, (min_spread_pct, max_spread_pct, min_samples))
    rows = cur.fetchall()
    if rows:
        print(f"{'Символ':<14} {'Кол':>5} {'Avg%':>6} {'Max%':>6} {'Liq $K':>8}  {'Сеть/DEX'}")
        print("-" * 60)
        for sym, cnt, avg, mx, liq, chain, dex in rows:
            print(f"{sym:<14} {cnt:>5} {avg:>6.2f} {mx:>6.2f} {liq/1000:>7.0f}K  {chain}/{dex}")
    else:
        print("  Нет данных с достаточным количеством сэмплов.")

    # ── 2. Направление движения (только чистые спреды) ──────────
    print(f"\n── Куда тянется цена [{min_spread_pct}–{max_spread_pct}%] ──────────────────────")
    cur.execute("""
        SELECT symbol,
               COUNT(*) as total,
               SUM(CASE WHEN direction = 1  THEN 1 ELSE 0 END) as to_dex,
               SUM(CASE WHEN direction = -1 THEN 1 ELSE 0 END) as to_futures,
               AVG(ABS(spread_pct))*100 as avg_spread,
               AVG(liquidity_usd) as avg_liq
        FROM spreads
        WHERE direction IS NOT NULL
          AND ABS(spread_pct)*100 BETWEEN ? AND ?
        GROUP BY symbol
        HAVING total >= ?
        ORDER BY total DESC
        LIMIT 25
    """, (min_spread_pct, max_spread_pct, min_samples))
    rows = cur.fetchall()

    if not rows:
        print("  Нет закрытых спредов в диапазоне. Подожди 30+ секунд после первых событий.")
    else:
        print(f"{'Символ':<14} {'Всего':>6} {'→DEX':>5} {'→FUT':>5} "
              f"{'Win%':>5} {'Avg%':>6} {'Liq $K':>8}  Победитель")
        print("-" * 72)
        for sym, total, to_dex, to_fut, avg_spr, avg_liq in rows:
            dex_pct = to_dex / total * 100
            fut_pct = to_fut / total * 100
            win_rate = max(dex_pct, fut_pct)
            winner_dir = "→DEX" if dex_pct >= fut_pct else "→FUT"
            flag = "✓✓" if win_rate >= 70 else ("✓" if win_rate >= 60 else "  ")
            print(f"{sym:<14} {total:>6} {to_dex:>5} {to_fut:>5} "
                  f"{win_rate:>4.0f}% {avg_spr:>5.2f}% {avg_liq/1000:>7.0f}K  {winner_dir} {flag}")

    # ── 3. Время закрытия спреда ─────────────────────────────────
    print(f"\n── Среднее время жизни спреда (сек) [{min_spread_pct}–{max_spread_pct}%] ────────")
    cur.execute("""
        SELECT symbol,
               AVG(close_ts - ts) as avg_sec,
               MIN(close_ts - ts) as min_sec,
               MAX(close_ts - ts) as max_sec,
               COUNT(*) as cnt
        FROM spreads
        WHERE close_ts IS NOT NULL
          AND direction IS NOT NULL
          AND ABS(spread_pct)*100 BETWEEN ? AND ?
        GROUP BY symbol
        HAVING cnt >= ?
        ORDER BY avg_sec
        LIMIT 15
    """, (min_spread_pct, max_spread_pct, min_samples))
    rows = cur.fetchall()
    if rows:
        print(f"{'Символ':<14} {'Avg(сек)':>9} {'Min':>6} {'Max':>6} {'Кол':>5}")
        print("-" * 45)
        for sym, avg_sec, min_sec, max_sec, cnt in rows:
            note = " ← быстро!" if avg_sec < 15 else ""
            print(f"{sym:<14} {avg_sec:>9.1f} {min_sec:>6.1f} {max_sec:>6.1f} {cnt:>5}{note}")
    else:
        print("  Нет данных.")

    # ── 4. Сводка по сетям ───────────────────────────────────────
    print(f"\n── Распределение по сетям [{min_spread_pct}–{max_spread_pct}%] ──────────────────")
    cur.execute("""
        SELECT chain,
               COUNT(*) as cnt,
               AVG(ABS(spread_pct))*100 as avg_spr,
               AVG(liquidity_usd) as avg_liq
        FROM spreads
        WHERE ABS(spread_pct)*100 BETWEEN ? AND ?
        GROUP BY chain
        ORDER BY cnt DESC
    """, (min_spread_pct, max_spread_pct))
    rows = cur.fetchall()
    for chain, cnt, avg, liq in rows:
        print(f"  {chain:<12} {cnt:>5} событий | avg спред {avg:.2f}% | avg liq ${liq/1000:.0f}K")

    # ── 5. ИТОГ: лучшие пары для торговли ───────────────────────
    print(f"\n{'='*65}")
    print(f"  ЛУЧШИЕ ПАРЫ ДЛЯ ТОРГОВЛИ  (win≥65%, спред {min_spread_pct}–{max_spread_pct}%, сэмплов≥{min_samples})")
    print(f"{'='*65}")
    cur.execute("""
        SELECT symbol,
               COUNT(*) as total,
               SUM(CASE WHEN direction = 1  THEN 1 ELSE 0 END) as to_dex,
               SUM(CASE WHEN direction = -1 THEN 1 ELSE 0 END) as to_futures,
               AVG(ABS(spread_pct))*100 as avg_spread,
               AVG(liquidity_usd) as avg_liq,
               AVG(close_ts - ts) as avg_close_sec,
               chain
        FROM spreads
        WHERE direction IS NOT NULL
          AND ABS(spread_pct)*100 BETWEEN ? AND ?
        GROUP BY symbol
        HAVING total >= ?
        ORDER BY total DESC
    """, (min_spread_pct, max_spread_pct, min_samples))
    rows = cur.fetchall()

    best = []
    for sym, total, to_dex, to_fut, avg_spr, avg_liq, avg_close, chain in rows:
        dex_pct  = to_dex  / total * 100
        fut_pct  = to_fut / total * 100
        win_rate = max(dex_pct, fut_pct)
        if win_rate >= 65:
            direction = "→DEX (SHORT fut)" if dex_pct > fut_pct else "→FUT (LONG fut)"
            best.append((sym, total, win_rate, avg_spr, avg_liq, avg_close, direction, chain))

    if not best:
        print("  Пока нет пар с win rate ≥ 65% в чистом диапазоне спредов.")
        print("  Дай сканеру поработать ещё — нужно больше закрытых сэмплов.")
    else:
        best.sort(key=lambda x: (x[2], x[1]), reverse=True)
        print(f"{'Символ':<14} {'N':>4} {'Win%':>5} {'Avg%':>6} {'Liq $K':>8} "
              f"{'T-close':>8}  Стратегия")
        print("-" * 78)
        for sym, total, wr, avg_spr, avg_liq, avg_close, direction, chain in best:
            print(f"{sym:<14} {total:>4} {wr:>4.0f}% {avg_spr:>5.2f}% "
                  f"{avg_liq/1000:>7.0f}K {avg_close:>7.1f}s  {direction}")

    print("\n" + "="*65)
    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--min-samples", type=int, default=3, help="Минимум наблюдений на символ")
    parser.add_argument("--min-spread", type=float, default=DEFAULT_MIN_SPREAD_PCT, help="Минимум спред %%")
    parser.add_argument("--max-spread", type=float, default=DEFAULT_MAX_SPREAD_PCT, help="Максимум спред %%")
    parser.add_argument("--db", type=str, default=DB_PATH, help="Путь к БД")
    args = parser.parse_args()
    DB_PATH = args.db
    analyze(args.min_samples, args.max_spread, args.min_spread)
