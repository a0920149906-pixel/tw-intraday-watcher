# -*- coding: utf-8 -*-
"""
Taiwan Intraday Execution & Crash-Velocity Watcher (Public Runner)
------------------------------------------------------------------
通用盤中精準執行與急殺速度監控器（設計為獨立 Public 倉庫執行，免費無上限 GitHub Actions 分鐘數）：
- 零核心策略機密、零硬編碼金鑰（全部憑證透過 GitHub Secrets 注入）。
- 每日 08:25 台北時間提早開機（吸收 GitHub cron 排隊延遲），常駐至 13:46 安全收工：
  1) 08:46:00 台北時間：精準執行前日收盤預約的微台指 (TMF) 避險調整單。
  2) 09:05:00 台北時間：精準執行前日收盤預約的月頻 ETF 調倉單（避開開盤前 5 分鐘滑價）。
  3) 09:00 ~ 13:30：全程監控 0050 盤中急殺速度（15 分鐘跌幅 <= -1.5% 或當日跌幅 <= -2.5%），
     一旦觸發即刻執行緊急 TMF 避險、發送 LINE 警報，並即時回寫私有帳本倉庫。
- 若已設定 SHIOAJI_API_KEY / SHIOAJI_SECRET_KEY，啟用永豐 Shioaji 即時 Tick 與模擬下單（預設鎖死 simulation=True）；
  若尚未設定，則自動改採盤中 5 分 K 輪詢模擬模式，確保監控與儀表板同步不中斷。
"""

from __future__ import annotations

import base64
import json
import os
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Deque, Dict, List, Optional, Tuple

import requests

TPE = timezone(timedelta(hours=8))

# 私有數據倉庫設定（透過加密 Secret JACKY_DATA_PAT 存取）
PRIVATE_OWNER = os.environ.get("PRIVATE_REPO_OWNER", "a0920149906-pixel")
PRIVATE_REPO = os.environ.get("PRIVATE_REPO_NAME", "Jacky")
PRIVATE_BRANCH = os.environ.get("PRIVATE_REPO_BRANCH", "main")
DASHBOARD_URL = os.environ.get(
    "DASHBOARD_URL", "https://a0920149906-pixel-jacky-app-yac61e.streamlit.app/"
)

# 急殺速度監控參數（可透過環境變數調整）
VEL_WINDOW_SEC = int(os.environ.get("VEL_WINDOW_SEC", str(15 * 60)))  # 15 分鐘滑動視窗
VEL_DROP_THRESH = float(os.environ.get("VEL_DROP_THRESH", "-0.015"))  # 15 分鐘急跌 -1.5%
DAY_DROP_THRESH = float(os.environ.get("DAY_DROP_THRESH", "-0.025"))  # 較昨收跌 -2.5%
EMERGENCY_TMF_HEDGE = float(os.environ.get("EMERGENCY_TMF_HEDGE", "0.70"))
BOND_ETFS = {"00719B", "00697B"}


def now_tpe() -> datetime:
    return datetime.now(TPE)


def gh_headers(pat: str) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {pat}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def gh_read_file(repo_path: str, pat: str) -> Tuple[Optional[str], Optional[str]]:
    if not pat:
        return None, None
    url = f"https://api.github.com/repos/{PRIVATE_OWNER}/{PRIVATE_REPO}/contents/{repo_path}"
    r = requests.get(url, headers=gh_headers(pat), params={"ref": PRIVATE_BRANCH}, timeout=15)
    if r.status_code != 200:
        return None, None
    data = r.json()
    content = base64.b64decode(data["content"]).decode("utf-8")
    return content, data.get("sha")


def gh_write_file(repo_path: str, content: str, message: str, pat: str) -> bool:
    if not pat:
        print(f"⚠️ 未設定 JACKY_DATA_PAT，略過回推 {repo_path}")
        return False
    _, sha = gh_read_file(repo_path, pat)
    url = f"https://api.github.com/repos/{PRIVATE_OWNER}/{PRIVATE_REPO}/contents/{repo_path}"
    payload: Dict[str, Any] = {
        "message": message,
        "content": base64.b64encode(content.encode("utf-8")).decode("ascii"),
        "branch": PRIVATE_BRANCH,
    }
    if sha:
        payload["sha"] = sha
    r = requests.put(url, headers=gh_headers(pat), json=payload, timeout=20)
    ok = r.status_code in (200, 201)
    print(f"GitHub sync {repo_path}: {'OK' if ok else f'FAIL ({r.status_code})'}")
    return ok


def push_line(text: str) -> None:
    uid = os.environ.get("LINE_USER_ID", "").strip()
    tok = os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "").strip()
    if not uid or not tok:
        return
    try:
        r = requests.post(
            "https://api.line.me/v2/bot/message/push",
            headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            json={"to": uid, "messages": [{"type": "text", "text": text}]},
            timeout=15,
        )
        print(f"LINE push: {r.status_code}")
    except Exception as exc:
        print(f"⚠️ LINE push error: {exc}")


def evaluate_crash_velocity(
    tick_window: Deque[Tuple[float, float]],
    now_ts: float,
    px: float,
    prev_close: Optional[float],
) -> Tuple[bool, float, float]:
    """純函數：更新滑動視窗並判斷是否觸發盤中急殺速度或單日急跌門檻。"""
    tick_window.append((now_ts, px))
    while tick_window and (now_ts - tick_window[0][0]) > VEL_WINDOW_SEC:
        tick_window.popleft()
    win_ret = (px / tick_window[0][1] - 1.0) if (tick_window and tick_window[0][1] > 0) else 0.0
    day_ret = (px / prev_close - 1.0) if (prev_close and prev_close > 0) else 0.0
    triggered = (win_ret <= VEL_DROP_THRESH) or (day_ret <= DAY_DROP_THRESH)
    return triggered, win_ret, day_ret


def fetch_yf_price(ticker: str) -> Tuple[Optional[float], Optional[float]]:
    """回傳 (最新盤中價, 昨收價)。"""
    import yfinance as yf

    try:
        d_day = yf.download(ticker, period="5d", interval="1d", progress=False, auto_adjust=True)
        prev_close = None
        if d_day is not None and len(d_day) >= 2:
            c = d_day["Close"]
            if hasattr(c, "iloc"):
                prev_close = float(c.iloc[-2].item() if hasattr(c.iloc[-2], "item") else c.iloc[-2])
        d_5m = yf.download(ticker, period="1d", interval="5m", progress=False, auto_adjust=True)
        if d_5m is not None and len(d_5m) > 0:
            c5 = d_5m["Close"].dropna()
            if len(c5) > 0:
                last_px = float(c5.iloc[-1].item() if hasattr(c5.iloc[-1], "item") else c5.iloc[-1])
                return last_px, prev_close
        if d_day is not None and len(d_day) >= 1:
            c = d_day["Close"].dropna()
            last_px = float(c.iloc[-1].item() if hasattr(c.iloc[-1], "item") else c.iloc[-1])
            return last_px, prev_close
    except Exception as exc:
        print(f"⚠️ yfinance quote error ({ticker}): {exc}")
    return None, None


def append_fills_to_private_repo(new_fills: List[Dict[str, Any]], pat: str) -> None:
    if not new_fills or not pat:
        return
    import io
    import pandas as pd

    existing_txt, _ = gh_read_file("data/sim_order_fills_log.csv", pat)
    df_new = pd.DataFrame(new_fills)
    if existing_txt:
        df_old = pd.read_csv(io.StringIO(existing_txt))
        df_all = pd.concat([df_old, df_new], ignore_index=True)
    else:
        df_all = df_new
    gh_write_file(
        "data/sim_order_fills_log.csv",
        df_all.to_csv(index=False),
        f"Intraday fill log update ({now_tpe().strftime('%Y-%m-%d %H:%M')})",
        pat,
    )




def _get_front_tmf_contract(api: Any) -> Any:
    """取得永豐 Shioaji 微型臺指期貨 (TMF) 最近月可交易合約（自動排除 R1/R2 跨月價差合約）。"""
    tmf_group = getattr(getattr(api.Contracts, "Futures", None), "TMF", None)
    if tmf_group is None:
        return None
    cands = []
    for c in tmf_group:
        code = str(getattr(c, "code", ""))
        deliv = str(getattr(c, "delivery_date", ""))
        if code and deliv and not code.endswith("R1") and not code.endswith("R2"):
            cands.append((deliv, c))
    if not cands:
        return None
    cands.sort(key=lambda x: x[0])
    return cands[0][1]


def place_shioaji_tmf_sim_order(
    api: Any,
    delta_short_lots: int,
    ref_pts: float = 23000.0,
    sim_mode: bool = True,
) -> Dict[str, Any]:
    """
    透過永豐 Shioaji 送出微台指 (TMF) 模擬委託（強制鎖死 simulation=True）。
    delta_short_lots > 0 代表增加避險（Sell / 賣出空單）；< 0 代表減少避險（Buy / 買進回補）。
    """
    if not sim_mode:
        raise RuntimeError("安全鎖：intraday_watcher 僅允許 simulation=True 模擬下單")
    if api is None or delta_short_lots == 0:
        return {"sent": False, "reason": "no_api_or_zero_delta", "lots": 0}
    try:
        import shioaji as sj  # type: ignore

        contract = _get_front_tmf_contract(api)
        if contract is None:
            return {"sent": False, "reason": "tmf_contract_not_found", "lots": 0}
        snap_px = ref_pts
        try:
            snaps = api.snapshots([contract])
            if snaps and float(getattr(snaps[0], "close", 0.0)) > 0:
                snap_px = float(snaps[0].close)
        except Exception:
            pass
        side_action = sj.constant.Action.Sell if delta_short_lots > 0 else sj.constant.Action.Buy
        qty = abs(int(delta_short_lots))
        order = api.Order(
            action=side_action,
            price=round(snap_px, 0),
            quantity=qty,
            price_type=sj.constant.FuturesPriceType.LMT,
            order_type=sj.constant.OrderType.ROD,
            octype=sj.constant.FuturesOCType.Auto,
            account=api.futopt_account,
        )
        trade = api.place_order(contract, order)
        code = str(getattr(contract, "code", "TMF"))
        print(f"✅ Shioaji TMF 模擬委託已送出：{code} {'SELL' if delta_short_lots > 0 else 'BUY'} {qty} 口 @ {snap_px:.0f}")
        return {"sent": True, "contract": code, "side": "SELL" if delta_short_lots > 0 else "BUY", "lots": qty, "price": snap_px, "trade": str(trade)}
    except Exception as exc:
        print(f"⚠️ Shioaji TMF 模擬下單失敗：{exc}")
        return {"sent": False, "reason": str(exc), "lots": 0}


def _estimate_tmf_lots(state: Dict[str, Any], hedge_ratio: float, ref_pts: float = 23000.0) -> int:
    """依帳本總淨值與進攻層約略權重（預設 27%）估算目標微台指避險口數。"""
    if hedge_ratio <= 1e-4:
        return 0
    nav_twd = float(state.get("last_nav_twd", 2_000_000.0) or 2_000_000.0)
    w_off = float(state.get("w_offense", 0.27) or 0.27)
    unit_val = max(ref_pts * 10.0, 1.0)
    return max(1, int(round((nav_twd * w_off * hedge_ratio) / unit_val)))


def run_daemon() -> None:
    pat = os.environ.get("JACKY_DATA_PAT", "").strip()
    sj_key = os.environ.get("SHIOAJI_API_KEY", "").strip()
    sj_sec = os.environ.get("SHIOAJI_SECRET_KEY", "").strip()
    sim_mode = os.environ.get("SHIOAJI_SIM", "1") != "0"  # 預設強制模擬盤
    dry_smoke = os.environ.get("SMOKE_TEST", "0") == "1"

    print(
        f"🚀 Intraday Watcher 啟動 | 台北時間 {now_tpe():%Y-%m-%d %H:%M:%S} | "
        f"Shioaji={'ENABLED' if (sj_key and sj_sec) else 'POLL_FALLBACK'} | simulation={sim_mode}"
    )

    state_txt, _ = gh_read_file("data/sim_ledger_state.json", pat)
    state: Dict[str, Any] = json.loads(state_txt) if state_txt else {}
    pending_etf = state.get("pending_orders", []) or []
    pending_tmf = state.get("pending_tmf_action")

    if dry_smoke:
        print(
            f"✅ SMOKE_TEST 通過 | 已連線私有倉庫={bool(state_txt)} | "
            f"待執行 ETF={len(pending_etf)} 筆 | 待執行 TMF={bool(pending_tmf)}"
        )
        return

    api = None
    tick_window: Deque[Tuple[float, float]] = deque()
    ref_prev_close: Optional[float] = None
    crash_triggered_today = False
    executed_open_tmf = False
    executed_open_etf = False
    new_fills: List[Dict[str, Any]] = []

    def handle_crash_trigger(px: float, win_ret: float, day_ret: float, src: str) -> None:
        nonlocal crash_triggered_today
        if crash_triggered_today:
            return
        crash_triggered_today = True
        ts_str = now_tpe().strftime("%Y-%m-%d %H:%M:%S")
        today_str = now_tpe().strftime("%Y-%m-%d")
        cur_h = float(state.get("tmf_hedge_ratio", 0.0))
        new_h = max(cur_h, EMERGENCY_TMF_HEDGE)
        cur_lots = _estimate_tmf_lots(state, cur_h)
        new_lots = _estimate_tmf_lots(state, new_h)
        delta_lots = max(1, new_lots - cur_lots) if new_h > cur_h else 0
        tmf_exec = place_shioaji_tmf_sim_order(api, delta_short_lots=delta_lots, sim_mode=sim_mode)
        msg = (
            f"🚨 [盤中急殺速度熔斷 | {ts_str}]\n"
            f"• 0050 現價：{px:.2f}（15m {win_ret*100:+.2f}% / 當日 {day_ret*100:+.2f}%）\n"
            f"• 緊急避險：TMF 目標避險比例 {cur_h*100:.1f}% → {new_h*100:.1f}%（來源：{src}）\n"
            f"🔗 儀表板：{DASHBOARD_URL}"
        )
        print(msg)
        push_line(msg)
        state["tmf_hedge_ratio"] = round(new_h, 4)
        state["intraday_crash_trigger"] = {
            "timestamp_taipei": ts_str,
            "price_0050": round(px, 2),
            "win_ret": round(win_ret, 4),
            "day_ret": round(day_ret, 4),
            "target_tmf_hedge": round(new_h, 4),
        }
        new_fills.append(
            {
                "timestamp_taipei": ts_str,
                "asof_date": today_str,
                "exec_session": "INTRADAY_CRASH_BREAKER",
                "coid": "TMF_HEDGE",
                "side": "SELL",
                "lots": max(1, delta_lots),
                "fill_price": round(float(tmf_exec.get("price", px)), 2),
                "notional_twd": 0,
                "fee_tax_twd": 0,
                "mode": "SHIOAJI_SIM" if api is not None else "SIMULATION",
            }
        )
        if pat and state:
            gh_write_file(
                "data/sim_ledger_state.json",
                json.dumps(state, ensure_ascii=False, indent=2),
                f"Intraday crash breaker triggered ({today_str})",
                pat,
            )
            append_fills_to_private_repo(new_fills, pat)
            new_fills.clear()

    # 若設定永豐金鑰，啟動即時 Tick 訂閱
    if sj_key and sj_sec:
        try:
            import shioaji as sj  # type: ignore

            api = sj.Shioaji(simulation=sim_mode)
            api.login(api_key=sj_key, secret_key=sj_sec)
            c0050 = api.Contracts.Stocks["0050"]
            ref_prev_close = float(api.snapshots([c0050])[0].reference)

            @api.on_tick_stk_v1()
            def _on_tick(exchange, tick):
                if tick.code != "0050" or crash_triggered_today:
                    return
                px = float(tick.close)
                trig, w_ret, d_ret = evaluate_crash_velocity(tick_window, time.time(), px, ref_prev_close)
                if trig:
                    handle_crash_trigger(px, w_ret, d_ret, src="Shioaji_Tick")

            api.quote.subscribe(c0050, quote_type=sj.constant.QuoteType.Tick, version=sj.constant.QuoteVersion.v1)
            print(f"✅ Shioaji 即時 Tick 訂閱成功（0050 昨收={ref_prev_close:.2f}）")
        except Exception as exc:
            print(f"⚠️ Shioaji 連線失敗，降級為盤中輪詢模式：{exc}")
            api = None

    last_poll_ts = 0.0
    try:
        while True:
            t = now_tpe()
            hhmm = (t.hour, t.minute)

            # 08:46:00 精準執行 TMF 預約單
            if hhmm >= (8, 46) and not executed_open_tmf:
                executed_open_tmf = True
                if pending_tmf:
                    prev_h = float(state.get("tmf_hedge_ratio", 0.0))
                    tgt = float(pending_tmf.get("target_tmf_hedge", 0.0))
                    prev_lots = _estimate_tmf_lots(state, prev_h)
                    tgt_lots = _estimate_tmf_lots(state, tgt)
                    delta_lots = tgt_lots - prev_lots
                    tmf_exec = place_shioaji_tmf_sim_order(api, delta_short_lots=delta_lots, sim_mode=sim_mode)
                    state["tmf_hedge_ratio"] = round(tgt, 4)
                    state["pending_tmf_action"] = None
                    print(f"[{t:%H:%M:%S}] ✅ 08:46 執行 TMF 避險預約單 → {tgt*100:.1f}% (delta={delta_lots:+d} 口, shioaji={tmf_exec.get('sent')})")
                    push_line(f"⏰ [08:46 開盤執行] 微台指 TMF 目標避險 {prev_h*100:.1f}% → {tgt*100:.1f}%（調整 {delta_lots:+d} 口）")
                    if delta_lots != 0:
                        new_fills.append({
                            "timestamp_taipei": t.strftime("%Y-%m-%d %H:%M:%S"),
                            "asof_date": t.strftime("%Y-%m-%d"),
                            "exec_session": "T+1_0846_TMF_OPEN",
                            "coid": str(tmf_exec.get("contract", "TMF_HEDGE")),
                            "side": "SELL" if delta_lots > 0 else "BUY",
                            "lots": abs(delta_lots),
                            "fill_price": round(float(tmf_exec.get("price", 23000.0)), 2),
                            "notional_twd": round(abs(delta_lots) * float(tmf_exec.get("price", 23000.0)) * 10.0, 0),
                            "fee_tax_twd": round(abs(delta_lots) * 20.0, 1),
                            "mode": "SHIOAJI_SIM" if tmf_exec.get("sent") else "SIMULATION",
                        })
                    if pat:
                        gh_write_file(
                            "data/sim_ledger_state.json",
                            json.dumps(state, ensure_ascii=False, indent=2),
                            f"08:46 TMF open execution ({t:%Y-%m-%d})",
                            pat,
                        )
                        if new_fills:
                            append_fills_to_private_repo(new_fills, pat)
                            new_fills.clear()

            # 09:05:00 精準執行月頻 ETF 預約單（避開開盤前 5 分鐘集合競價滑價）
            if hhmm >= (9, 5) and not executed_open_etf:
                executed_open_etf = True
                if pending_etf:
                    print(f"[{t:%H:%M:%S}] ✅ 09:05 開始執行 {len(pending_etf)} 筆月頻 ETF 預約單")
                    # 若有 Shioaji 則送出模擬限價單；同時更新帳本狀態
                    pos = state.get("positions_lots", {}) or {}
                    cash = float(state.get("cash_twd", 0.0))
                    for req in sorted(pending_etf, key=lambda r: int(r["delta_lots"])):
                        coid, delta = req["coid"], int(req["delta_lots"])
                        if delta == 0:
                            continue
                        px_live, _ = fetch_yf_price(f"{coid}.TWO" if coid in BOND_ETFS else f"{coid}.TW")
                        if not px_live:
                            continue
                        notional = abs(delta) * 1000.0 * px_live
                        fee = max(20.0, notional * 0.001425 * 0.28)
                        tax = 0.0 if (delta > 0 or coid in BOND_ETFS) else notional * 0.001
                        if delta > 0:
                            cash -= notional + fee
                        else:
                            cash += notional - fee - tax
                        pos[coid] = int(pos.get(coid, 0)) + delta
                        if api is not None:
                            try:
                                import shioaji as sj  # type: ignore

                                contract = api.Contracts.Stocks[coid]
                                order = api.Order(
                                    price=round(px_live, 2),
                                    quantity=abs(delta),
                                    action=sj.constant.Action.Buy if delta > 0 else sj.constant.Action.Sell,
                                    price_type=sj.constant.StockPriceType.LMT,
                                    order_type=sj.constant.OrderType.ROD,
                                    account=api.stock_account,
                                )
                                api.place_order(contract, order)
                            except Exception as exc:
                                print(f"⚠️ Shioaji ETF 模擬下單失敗 ({coid}): {exc}")
                        new_fills.append(
                            {
                                "timestamp_taipei": t.strftime("%Y-%m-%d %H:%M:%S"),
                                "asof_date": t.strftime("%Y-%m-%d"),
                                "exec_session": "T+1_0905_OPEN",
                                "coid": coid,
                                "side": "BUY" if delta > 0 else "SELL",
                                "lots": abs(delta),
                                "fill_price": round(px_live, 2),
                                "notional_twd": round(notional, 0),
                                "fee_tax_twd": round(fee + tax, 1),
                                "mode": "SHIOAJI_SIM" if api is not None else "SIMULATION",
                            }
                        )
                    state["cash_twd"] = round(cash, 2)
                    state["positions_lots"] = pos
                    state["pending_orders"] = []
                    state["last_etf_rebal_date"] = t.strftime("%Y-%m-%d")
                    if pat:
                        gh_write_file(
                            "data/sim_ledger_state.json",
                            json.dumps(state, ensure_ascii=False, indent=2),
                            f"09:05 ETF open execution ({t:%Y-%m-%d})",
                            pat,
                        )
                        append_fills_to_private_repo(new_fills, pat)
                        new_fills.clear()

            # 無 Shioaji 時的盤中輪詢急殺監控（09:00 ~ 13:30 每 60 秒檢查一次）
            if api is None and (9, 0) <= hhmm <= (13, 30) and not crash_triggered_today:
                now_ts = time.time()
                if now_ts - last_poll_ts >= 60.0:
                    last_poll_ts = now_ts
                    px, pc = fetch_yf_price("0050.TW")
                    if pc:
                        ref_prev_close = pc
                    if px:
                        trig, w_ret, d_ret = evaluate_crash_velocity(tick_window, now_ts, px, ref_prev_close)
                        if trig:
                            handle_crash_trigger(px, w_ret, d_ret, src="Intraday_5m_Poll")

            # 13:46 期貨收盤後自動結束常駐
            if hhmm >= (13, 46):
                print(f"[{t:%H:%M:%S}] 期貨收盤，Intraday Watcher 安全收工。")
                break

            time.sleep(2.0)
    finally:
        if api is not None:
            try:
                api.logout()
            except Exception:
                pass


if __name__ == "__main__":
    run_daemon()
