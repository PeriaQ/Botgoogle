#!/usr/bin/env python3
"""Детальный анализ датасета за последние 7 дней"""
import json
from datetime import datetime, timezone, timedelta
from collections import defaultdict

def load_trades(path):
    trades = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    trades.append(json.loads(line))
                except:
                    pass
    return trades

def get_ts(t):
    for k in ['close_time', 'open_time', 'timestamp', 'ts', 'created_at']:
        v = t.get(k)
        if v:
            return float(v)
    return None

def is_win(t):
    outcome = t.get('outcome', '')
    exit_r = t.get('exit_reason', '')
    return (
        outcome in ('win', 'WIN', True, 1, 'tp1', 'tp2', 'tp3') or
        str(outcome).lower() == 'win' or
        str(exit_r).lower() in ('tp1', 'tp2', 'tp3', 'take_profit', 'trailing_stop_profit')
    )

def is_loss(t):
    outcome = t.get('outcome', '')
    exit_r = t.get('exit_reason', '')
    return (
        outcome in ('loss', 'LOSS', False, 0, 'sl', 'stop') or
        str(outcome).lower() == 'loss' or
        str(exit_r).lower() in ('sl', 'stop_loss', 'hard_cap', 'timeout_sl')
    )

def fmt(v, decimals=2):
    if v is None:
        return 'N/A'
    return f"{v:+.{decimals}f}" if isinstance(v, float) else str(v)

# ── Load ────────────────────────────────────────────────────────────────
all_trades = load_trades('/home/ubuntu/bot/training_dataset.jsonl')
cutoff = (datetime.now(tz=timezone.utc) - timedelta(days=7)).timestamp()
trades = [t for t in all_trades if (get_ts(t) or 0) >= cutoff]

print("=" * 70)
print("  ДЕТАЛЬНЫЙ АНАЛИЗ ДАТАСЕТА — ПОСЛЕДНИЕ 7 ДНЕЙ")
print(f"  Анализ выполнен: {datetime.now(tz=timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
print("=" * 70)
print(f"\n📊 Всего записей в датасете: {len(all_trades)} | За 7 дней: {len(trades)}")

if not trades:
    print("⚠️  Нет сделок за последние 7 дней")
    exit(0)

# ── Date range ──────────────────────────────────────────────────────────
ts_list = [get_ts(t) for t in trades if get_ts(t)]
if ts_list:
    dt_from = datetime.fromtimestamp(min(ts_list), tz=timezone.utc).strftime('%Y-%m-%d %H:%M')
    dt_to   = datetime.fromtimestamp(max(ts_list), tz=timezone.utc).strftime('%Y-%m-%d %H:%M')
    print(f"📅 Период: {dt_from}  →  {dt_to} UTC")

# ── Basic stats ─────────────────────────────────────────────────────────
wins   = [t for t in trades if is_win(t)]
losses = [t for t in trades if is_loss(t)]
others = [t for t in trades if not is_win(t) and not is_loss(t)]
total  = len(trades)

pnl_all   = [float(t.get('pnl', 0) or 0) for t in trades]
pnl_wins  = [float(t.get('pnl', 0) or 0) for t in wins]
pnl_losses= [float(t.get('pnl', 0) or 0) for t in losses]

total_pnl = sum(pnl_all)
win_rate  = len(wins) / total * 100 if total else 0
avg_win   = sum(pnl_wins)  / len(pnl_wins)  if pnl_wins  else 0
avg_loss  = sum(pnl_losses)/ len(pnl_losses) if pnl_losses else 0
gross_win = sum(p for p in pnl_all if p > 0)
gross_loss= abs(sum(p for p in pnl_all if p < 0))
pf = gross_win / gross_loss if gross_loss > 0 else float('inf')

print("\n" + "─" * 70)
print("  📈  ОБЩАЯ СТАТИСТИКА")
print("─" * 70)
print(f"  Всего сделок:      {total:>5}")
print(f"  Выигрышей:         {len(wins):>5}  ({win_rate:.1f}%)")
print(f"  Проигрышей:        {len(losses):>5}  ({len(losses)/total*100:.1f}%)")
print(f"  Прочие (timeout):  {len(others):>5}  ({len(others)/total*100:.1f}%)")
print(f"\n  Суммарный PnL:     {fmt(total_pnl)} USDT")
print(f"  Средний выигрыш:   {fmt(avg_win)} USDT")
print(f"  Средний проигрыш:  {fmt(avg_loss)} USDT")
print(f"  Профит-фактор:     {pf:.2f}")
print(f"  Gross Win:         {fmt(gross_win)} USDT")
print(f"  Gross Loss:       -{fmt(abs(gross_loss))[1:]} USDT")

# ── Cumulative equity ───────────────────────────────────────────────────
sorted_trades = sorted(trades, key=lambda t: get_ts(t) or 0)
equity = 0
min_eq = 0
max_eq = 0
for t in sorted_trades:
    equity += float(t.get('pnl', 0) or 0)
    min_eq = min(min_eq, equity)
    max_eq = max(max_eq, equity)

print(f"\n  Пиковая просадка:  {fmt(min_eq)} USDT")
print(f"  Пиковая прибыль:   {fmt(max_eq)} USDT")

# ── By regime ───────────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  🌡️  РАЗБИВКА ПО РЕЖИМУ РЫНКА")
print("─" * 70)
print(f"  {'Режим':<20} {'Сделок':>7} {'WR%':>7} {'Avg PnL':>9} {'Sum PnL':>9}")
print(f"  {'─'*20} {'─'*7} {'─'*7} {'─'*9} {'─'*9}")

regime_data = defaultdict(list)
for t in trades:
    r = str(t.get('regime') or 'UNKNOWN').upper()
    regime_data[r].append(t)

for r, ts in sorted(regime_data.items()):
    w = [x for x in ts if is_win(x)]
    wr = len(w)/len(ts)*100 if ts else 0
    pnls = [float(x.get('pnl', 0) or 0) for x in ts]
    avg_p = sum(pnls)/len(pnls) if pnls else 0
    print(f"  {r:<20} {len(ts):>7} {wr:>6.1f}% {avg_p:>+9.3f} {sum(pnls):>+9.3f}")

# ── By symbol ───────────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  💱  ТОП МОНЕТ (по кол-ву сделок)")
print("─" * 70)
print(f"  {'Символ':<20} {'Сделок':>7} {'WR%':>7} {'Avg PnL':>9} {'Sum PnL':>9}")
print(f"  {'─'*20} {'─'*7} {'─'*7} {'─'*9} {'─'*9}")

sym_data = defaultdict(list)
for t in trades:
    s = str(t.get('symbol') or 'UNKNOWN').replace('/USDT:USDT','').replace('USDT','')
    sym_data[s].append(t)

for s, ts in sorted(sym_data.items(), key=lambda x: -len(x[1]))[:15]:
    w = [x for x in ts if is_win(x)]
    wr = len(w)/len(ts)*100 if ts else 0
    pnls = [float(x.get('pnl', 0) or 0) for x in ts]
    avg_p = sum(pnls)/len(pnls) if pnls else 0
    print(f"  {s:<20} {len(ts):>7} {wr:>6.1f}% {avg_p:>+9.4f} {sum(pnls):>+9.4f}")

# ── By exit reason ─────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  🚪  ПРИЧИНЫ ЗАКРЫТИЯ")
print("─" * 70)
exit_data = defaultdict(list)
for t in trades:
    er = str(t.get('exit_reason') or t.get('raw_exit_reason') or 'unknown').lower()
    exit_data[er].append(t)

for er, ts in sorted(exit_data.items(), key=lambda x: -len(x[1])):
    pnls = [float(x.get('pnl', 0) or 0) for x in ts]
    avg_p = sum(pnls)/len(pnls) if pnls else 0
    print(f"  {er:<35} {len(ts):>5} сделок  avg={avg_p:+.4f}  sum={sum(pnls):+.4f}")

# ── By side ─────────────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  ↕️  LONG vs SHORT")
print("─" * 70)
for side_name in ['LONG', 'SHORT']:
    st = [t for t in trades if str(t.get('side','')).upper() == side_name]
    if not st:
        continue
    sw = [t for t in st if is_win(t)]
    wr = len(sw)/len(st)*100 if st else 0
    pnls = [float(x.get('pnl', 0) or 0) for x in st]
    print(f"  {side_name}: {len(st)} сделок | WR={wr:.1f}% | Avg={sum(pnls)/len(pnls):+.4f} | Sum={sum(pnls):+.4f}")

# ── Score distribution ──────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  🎯  РАСПРЕДЕЛЕНИЕ СКОРОВ")
print("─" * 70)
score_buckets = defaultdict(list)
for t in trades:
    sc = t.get('amr_score') or t.get('score') or t.get('entry_score')
    try:
        sc = float(sc)
        if sc >= 90:   bucket = '90-100'
        elif sc >= 80: bucket = '80-89'
        elif sc >= 75: bucket = '75-79'
        elif sc >= 70: bucket = '70-74'
        else:          bucket = '<70'
    except:
        bucket = 'unknown'
    score_buckets[bucket].append(t)

for bucket in ['90-100','80-89','75-79','70-74','<70','unknown']:
    ts = score_buckets.get(bucket, [])
    if not ts:
        continue
    w = [x for x in ts if is_win(x)]
    wr = len(w)/len(ts)*100 if ts else 0
    pnls = [float(x.get('pnl', 0) or 0) for x in ts]
    print(f"  Score {bucket:<10} {len(ts):>5} сделок | WR={wr:.1f}% | Sum PnL={sum(pnls):+.4f}")

# ── Hold time ───────────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  ⏱️  ДЛИТЕЛЬНОСТЬ УДЕРЖАНИЯ")
print("─" * 70)
hold_times = [float(t.get('hold_minutes', 0) or 0) for t in trades if t.get('hold_minutes')]
if hold_times:
    print(f"  Медиана удержания: {sorted(hold_times)[len(hold_times)//2]:.0f} мин")
    print(f"  Среднее удержание: {sum(hold_times)/len(hold_times):.0f} мин")
    print(f"  Максимальное:      {max(hold_times):.0f} мин")
    print(f"  Минимальное:       {min(hold_times):.0f} мин")

    win_hold  = [float(t.get('hold_minutes', 0) or 0) for t in wins  if t.get('hold_minutes')]
    loss_hold = [float(t.get('hold_minutes', 0) or 0) for t in losses if t.get('hold_minutes')]
    if win_hold:
        print(f"  Ср. удержание WIN: {sum(win_hold)/len(win_hold):.0f} мин")
    if loss_hold:
        print(f"  Ср. удержание LOSS:{sum(loss_hold)/len(loss_hold):.0f} мин")

# ── Daily breakdown ──────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  📅  ПО ДНЯМ")
print("─" * 70)
print(f"  {'День':<12} {'Сделок':>7} {'WR%':>7} {'PnL':>9}")
day_data = defaultdict(list)
for t in sorted_trades:
    ts_val = get_ts(t)
    if ts_val:
        day = datetime.fromtimestamp(ts_val, tz=timezone.utc).strftime('%Y-%m-%d')
        day_data[day].append(t)

for day in sorted(day_data.keys()):
    ts = day_data[day]
    w = [x for x in ts if is_win(x)]
    wr = len(w)/len(ts)*100 if ts else 0
    pnl_day = sum(float(x.get('pnl',0) or 0) for x in ts)
    bar = '▓' * int(max(0, pnl_day) * 20) if pnl_day >= 0 else '░' * int(abs(pnl_day) * 20)
    bar = bar[:20]
    print(f"  {day:<12} {len(ts):>7} {wr:>6.1f}% {pnl_day:>+9.4f}  {bar}")

# ── Worst trades ────────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  🔴  ТОП-5 ХУДШИХ СДЕЛОК")
print("─" * 70)
worst = sorted(trades, key=lambda t: float(t.get('pnl',0) or 0))[:5]
for t in worst:
    ts_val = get_ts(t)
    dt_str = datetime.fromtimestamp(ts_val, tz=timezone.utc).strftime('%m-%d %H:%M') if ts_val else '?'
    sym = str(t.get('symbol','')).replace('/USDT:USDT','')
    print(f"  [{dt_str}] {sym:<18} {t.get('side','?'):<6} PnL={float(t.get('pnl',0) or 0):+.4f}  exit={t.get('exit_reason','?')}  regime={t.get('regime','?')}")

# ── Best trades ─────────────────────────────────────────────────────────
print("\n" + "─" * 70)
print("  🟢  ТОП-5 ЛУЧШИХ СДЕЛОК")
print("─" * 70)
best = sorted(trades, key=lambda t: -float(t.get('pnl',0) or 0))[:5]
for t in best:
    ts_val = get_ts(t)
    dt_str = datetime.fromtimestamp(ts_val, tz=timezone.utc).strftime('%m-%d %H:%M') if ts_val else '?'
    sym = str(t.get('symbol','')).replace('/USDT:USDT','')
    print(f"  [{dt_str}] {sym:<18} {t.get('side','?'):<6} PnL={float(t.get('pnl',0) or 0):+.4f}  exit={t.get('exit_reason','?')}  regime={t.get('regime','?')}")

print("\n" + "=" * 70)
print("  ВЫВОДЫ")
print("=" * 70)

# Auto conclusions
if win_rate < 40:
    print(f"  ⚠️  WR={win_rate:.1f}% — критически низкий! Минимум для безубытка ≈40-45%")
elif win_rate < 50:
    print(f"  ⚠️  WR={win_rate:.1f}% — ниже среднего. Нужно повысить порог входа.")
else:
    print(f"  ✅  WR={win_rate:.1f}% — приемлемый уровень.")

if pf < 1.0:
    print(f"  ⚠️  Profit Factor={pf:.2f} < 1.0 — стратегия убыточна в целом!")
elif pf < 1.5:
    print(f"  ⚠️  Profit Factor={pf:.2f} — низкий. Нужно увеличить R:R.")
else:
    print(f"  ✅  Profit Factor={pf:.2f} — хороший.")

if avg_win and avg_loss and abs(avg_loss) > 0:
    rr = avg_win / abs(avg_loss) if avg_loss < 0 else avg_win
    print(f"  📊  Реальный R:R = {rr:.2f}  (avg_win={avg_win:+.4f} / avg_loss={avg_loss:+.4f})")

if total_pnl < 0:
    print(f"  ❌  Итоговый PnL за 7 дней: {total_pnl:+.4f} USDT — убыток.")
else:
    print(f"  ✅  Итоговый PnL за 7 дней: {total_pnl:+.4f} USDT — прибыль.")

print("=" * 70)
