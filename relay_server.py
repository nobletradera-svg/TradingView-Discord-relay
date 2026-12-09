import os
import re
import json
import asyncio
import sqlite3
import datetime
from typing import Optional, Union
from fastapi import FastAPI, Request, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import httpx

app = FastAPI(title="TradingView & MT5 Relay Server", version="5.1.0")

# ------------------------------------------------------------------------------
# 環境変数設定
# ------------------------------------------------------------------------------
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "MY_SECRET_KEY_2026_ADMIN")

# A〜C: MT5 実約定・実損益専用チャンネル
DISCORD_WEBHOOK_A = os.getenv("DISCORD_WEBHOOK_A_URL", "")  # MT5 決済完了通知用 (即時)
DISCORD_WEBHOOK_B = os.getenv("DISCORD_WEBHOOK_B_URL", "")  # MT5 トレード完了 成績カード用 (実損益)
DISCORD_WEBHOOK_C = os.getenv("DISCORD_WEBHOOK_C_URL", "")  # MT5 新規エントリー実約定用 (即時)

# D: TradingView シグナル速報専用 (1チャンネル集約)
DISCORD_WEBHOOK_D = os.getenv("DISCORD_WEBHOOK_D_URL", "")  # TV シグナル速報用

# E: 運営監視用 (MT5 SKIP / ERROR・システム異常、未設定なら送信しない)
DISCORD_WEBHOOK_E = os.getenv("DISCORD_WEBHOOK_E_URL", "")  # 運営監視用 (任意)

# 運営MT5への自動売買転送先
MT5_ENDPOINT_URL = os.getenv("MT5_ENDPOINT_URL", "")
DB_PATH = os.getenv("DB_PATH", "trades.db")

# ------------------------------------------------------------------------------
# 銘柄名 (シンボル) 自動変換マップ (TV側銘柄 -> MT5ブローカー銘柄)
# ------------------------------------------------------------------------------
SYMBOL_MAP = {
    "XAUUSD": "GOLD#",
    "GOLD": "GOLD#",
    "BTCUSD": "BTCUSD#",
    "BTCUSDT": "BTCUSD#",
    "BTCUSD.P": "BTCUSD#",
    "USDJPY": "USDJPY#",
    "EURUSD": "EURUSD#",
    "GBPJPY": "GBPJPY#",
}


def convert_symbol_for_mt5(symbol: str) -> str:
    """TradingViewの銘柄名をMT5ブローカーの銘柄名へ安全に変換"""
    if not symbol:
        return "UNKNOWN"
    raw_sym = symbol.strip().upper()
    if raw_sym in SYMBOL_MAP:
        return SYMBOL_MAP[raw_sym]
    if raw_sym.startswith("BTC"):
        return "BTCUSD#"
    if raw_sym.startswith("XAU"):
        return "GOLD#"
    return raw_sym


def calc_point_value(symbol: str) -> float:
    """銘柄ごとのPips計算用ポイント値"""
    sym = symbol.upper()
    if "GOLD" in sym or "XAU" in sym:
        return 0.1
    elif "BTC" in sym or "ETH" in sym or "CRYPTO" in sym:
        return 1.0
    elif "JPY" in sym:
        return 0.01
    return 0.0001


def format_price(price: float, symbol: str) -> str:
    """銘柄に応じた価格表示フォーマット"""
    sym = symbol.upper()
    if "GOLD" in sym or "XAU" in sym or "JPY" in sym or "BTC" in sym:
        return f"{price:.2f}"
    return f"{price:.5f}"


def format_display_symbol(symbol: str) -> str:
    """TV通知カード用の見やすい銘柄表記"""
    sym_u = (symbol or "").upper()
    if "XAU" in sym_u or "GOLD" in sym_u:
        return "GOLD"
    return symbol


def init_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    # 既存のTV用テーブル（互換維持）
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS active_trades (
            trade_id TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            action TEXT NOT NULL,
            entry_price REAL NOT NULL,
            entry_time TEXT NOT NULL,
            volume REAL DEFAULT 0.1,
            point_value REAL DEFAULT 0.01
        )
    """)
    # MT5実約定用のエントリー記録テーブル（SERVER_CLOSE時の補完用）
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS mt5_trades (
            ticket INTEGER PRIMARY KEY,
            symbol TEXT NOT NULL,
            action TEXT NOT NULL,
            lot REAL DEFAULT 0.01,
            open_price REAL NOT NULL,
            entry_time TEXT NOT NULL,
            account TEXT DEFAULT ''
        )
    """)
    conn.commit()
    conn.close()


init_db()


# ------------------------------------------------------------------------------
# リクエストスキーマ
# ------------------------------------------------------------------------------
class AlertPayload(BaseModel):
    secret: Optional[str] = Field(default="")
    action: str = Field(..., description="BUY, SELL, CLOSE_BUY, CLOSE_SELL など")
    symbol: str = Field(...)
    price: float = Field(...)
    time: Optional[Union[int, float, str]] = Field(default=None)
    trigger_mode: Optional[str] = Field(default="confirmed")
    reason: Optional[str] = Field(default="Band")
    alert_type: Optional[str] = Field(default=None)
    trade_id: Optional[str] = Field(default=None)
    volume: Optional[float] = Field(default=0.1)
    point_value: Optional[float] = Field(default=None)


class Mt5NotifyPayload(BaseModel):
    event_type: str = Field(..., description="ENTRY, CLOSE, SERVER_CLOSE, SKIP, ERROR")
    account: Optional[str] = Field(default="")
    symbol: str = Field(...)
    magic: Optional[int] = Field(default=0)
    action: Optional[str] = Field(default="")
    ticket: Optional[int] = Field(default=0)
    lot: Optional[float] = Field(default=0.0)
    open_price: Optional[float] = Field(default=0.0)
    close_price: Optional[float] = Field(default=0.0)
    tv_price: Optional[float] = Field(default=0.0)
    price_diff: Optional[float] = Field(default=0.0)
    spread_pips: Optional[float] = Field(default=0.0)
    profit_jpy: Optional[float] = Field(default=0.0)
    reason: Optional[str] = Field(default="-")
    timestamp_jst: Optional[str] = Field(default="")


def get_jst_now_str() -> str:
    """リアルタイム受信時刻 (JST 日本標準時) を取得"""
    now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9)))
    return now.strftime("%Y-%m-%d %H:%M:%S")


def align_lines(items: list[tuple[str, str]]) -> str:
    """全角・半角文字幅を考慮してコロン(:)の位置を揃え整列"""
    max_len = max(sum(2 if ord(c) > 127 else 1 for c in label) for label, _ in items)
    lines = []
    for label, val in items:
        w = sum(2 if ord(c) > 127 else 1 for c in label)
        lines.append(f"・{label}{' ' * (max_len - w)} : {val}")
    return "\n".join(lines)


async def send_discord_webhook(url: str, payload: dict):
    """Discordへ送信（429レート制限時は待機して最大3回まで自動リトライ）"""
    if not url:
        return
    max_retries = 3
    async with httpx.AsyncClient() as client:
        for attempt in range(1, max_retries + 1):
            try:
                res = await client.post(url, json=payload, timeout=10.0)
                if res.status_code == 429:
                    retry_after_raw = res.headers.get("Retry-After", "3")
                    try:
                        wait_sec = float(retry_after_raw)
                    except ValueError:
                        wait_sec = 3.0
                    # 長時間ブロック（例: 60秒超）の場合はログだけ残して終了
                    if wait_sec > 30.0:
                        print(f"[ERROR] Discord 429 長時間制限 ({wait_sec}s): {res.text}")
                        return
                    wait_sec = max(wait_sec, 1.5)
                    print(f"[WARN] Discord 429 レート制限 ({attempt}/{max_retries}) -> {wait_sec:.1f}秒後に再試行")
                    await asyncio.sleep(wait_sec)
                    continue
                elif res.status_code >= 400:
                    print(f"[ERROR] Discord応答エラー ({res.status_code}): {res.text}")
                return
            except Exception as e:
                print(f"[ERROR] Discord送信失敗 ({attempt}/{max_retries}): {e}")
                if attempt < max_retries:
                    await asyncio.sleep(2.0)


async def send_discord_sequence(tasks: list[tuple[str, dict]]):
    """複数チャンネルへの送信を少し間隔を空けて順番に実行（瞬間集中による429回避）"""
    for idx, (url, payload) in enumerate(tasks):
        if not url:
            continue
        if idx > 0:
            await asyncio.sleep(0.8)
        await send_discord_webhook(url, payload)


async def forward_to_mt5(payload_dict: dict):
    if not MT5_ENDPOINT_URL:
        print("[INFO] MT5連携URLが未設定のため、MT5転送はスキップされました。")
        return
    async with httpx.AsyncClient() as client:
        try:
            res = await client.post(MT5_ENDPOINT_URL, json=payload_dict, timeout=5.0)
            print(f"[MT5] 転送成功 応答コード: {res.status_code}")
        except Exception as e:
            print(f"[ERROR] MT5転送失敗: {e}")


def parse_raw_text_payload(body_text: str) -> Optional[dict]:
    """JSON以外のテキスト形式アラートから必要情報を正規表現で安全に抽出"""
    try:
        action_match = re.search(
            r"\b(BUY|SELL|CLOSE_BUY|CLOSE_SELL|CLOSE_ALL|COUNTER_BUY|COUNTER_SELL)\b",
            body_text,
            re.IGNORECASE,
        )
        if not action_match:
            return None
        action = action_match.group(1).upper()

        secret_match = re.search(r'(?:secret|key)["\':\s=]+([^",\s\n]+)', body_text, re.IGNORECASE)
        secret = secret_match.group(1) if secret_match else ""

        symbol_match = re.search(
            r'(?:symbol|通貨ペア)["\':\s=]+([A-Z0-9_\.#]+)', body_text, re.IGNORECASE
        )
        if not symbol_match:
            symbol_match = re.search(
                r"\((XAUUSD|GOLD|BTCUSD|USDJPY|[A-Z0-9_\.#]+)\)", body_text, re.IGNORECASE
            )
        symbol = symbol_match.group(1) if symbol_match else "XAUUSD"

        price_match = re.search(
            r'(?:価格|price)["\':\s=]+([0-9]+\.?[0-9]*)', body_text, re.IGNORECASE
        )
        if not price_match:
            price_match = re.search(r"([0-9]+\.[0-9]+)", body_text)
        price = float(price_match.group(1)) if price_match else 0.0

        reason_match = re.search(
            r'(?:発動条件|理由|reason)["\':\s=]+([^\n,"]+)', body_text, re.IGNORECASE
        )
        reason = reason_match.group(1).strip() if reason_match else "Signal"

        return {
            "secret": secret,
            "action": action,
            "symbol": symbol,
            "price": price,
            "reason": reason,
            "trigger_mode": "realtime" if "リアルタイム" in body_text else "confirmed",
        }
    except Exception as e:
        print(f"[WARN] テキスト抽出失敗: {e}")
        return None


# ==============================================================================
# 1. TradingView Webhook 受信エンドポイント
#    - 運営MT5への転送 (MT5_ENDPOINT_URL)
#    - チャンネルD (DISCORD_WEBHOOK_D_URL) へシグナル速報を1本化送信
# ==============================================================================
@app.post("/webhook")
async def handle_webhook(request: Request, background_tasks: BackgroundTasks):
    body_bytes = await request.body()
    body_text = body_bytes.decode("utf-8").strip()

    payload_dict = None

    # 1. JSON形式としてパース試行
    try:
        raw_json = json.loads(body_text)
        if isinstance(raw_json, dict):
            payload_dict = raw_json
    except Exception:
        pass

    # 2. テキスト抽出を試行
    if not payload_dict:
        extracted = parse_raw_text_payload(body_text)
        if extracted:
            payload_dict = extracted

    # 3. 解析失敗時 -> 運営監視用 (チャンネルE) へ通知
    if not payload_dict or "action" not in payload_dict or "symbol" not in payload_dict:
        dt_now = get_jst_now_str()
        err_msg = (
            f"⚠️【緊急通知】TV Webhookパース失敗\n"
            f"・受信日時 : {dt_now}\n"
            f"・エラー   : JSON/テキスト解析不能\n"
            f"・受信内容 : {body_text[:200]}"
        )
        print(f"[ERROR] Webhookパース失敗: {body_text}")
        if DISCORD_WEBHOOK_E:
            background_tasks.add_task(
                send_discord_webhook, DISCORD_WEBHOOK_E, {"content": f"```text\n{err_msg}\n```"}
            )
        return JSONResponse(
            status_code=400,
            content={
                "status": "error",
                "message": "⚠️ [パース失敗] 有効なシグナル項目(action/symbol)を抽出できませんでした。",
            },
        )

    try:
        payload = AlertPayload(**payload_dict)
    except Exception as e:
        return JSONResponse(
            status_code=422, content={"status": "error", "message": f"フィールド検証エラー: {str(e)}"}
        )

    # 4. 認証キー検証 -> 不一致時は運営監視用 (チャンネルE) へ通知
    if WEBHOOK_SECRET and payload.secret != WEBHOOK_SECRET:
        dt_now = get_jst_now_str()
        print(f"[SECURITY] 認証キー不一致で拒否: 届いたキー='{payload.secret}'")
        err_msg = (
            f"🚨【セキュリティ拒否】TV 認証キー不一致\n"
            f"・受信日時 : {dt_now}\n"
            f"・届いたキー: '{payload.secret}'\n"
            f"・銘柄/方向 : {payload.symbol} / {payload.action}"
        )
        if DISCORD_WEBHOOK_E:
            background_tasks.add_task(
                send_discord_webhook, DISCORD_WEBHOOK_E, {"content": f"```text\n{err_msg}\n```"}
            )
        return JSONResponse(
            status_code=401,
            content={
                "status": "unauthorized",
                "message": f"🚨 [拒否] 認証キーが不一致です。(届いたキー: '{payload.secret}')",
            },
        )

    action_upper = payload.action.upper()
    dt_str = get_jst_now_str()
    mode_str = "確定足" if payload.trigger_mode == "confirmed" else "リアルタイム"

    mt5_symbol = convert_symbol_for_mt5(payload.symbol)
    mt5_payload_dict = payload.model_dump()
    mt5_payload_dict["symbol"] = mt5_symbol

    display_symbol = format_display_symbol(payload.symbol)

    # エントリー系・決済系ともに、MT5へ転送し、DiscordはチャンネルDへシグナル速報を送信
    is_entry = action_upper in ["BUY", "SELL", "COUNTER_BUY", "COUNTER_SELL"]
    is_exit = action_upper in ["CLOSE_BUY", "CLOSE_SELL", "CLOSE_ALL"]

    if is_entry or is_exit:
        if is_entry:
            act_clean = "BUY" if "BUY" in action_upper else "SELL"
            icon = "🟢" if act_clean == "BUY" else "🔴"
            title_label = f"{icon}【TVシグナル：{act_clean}】"
            items_d = [
                ("銘柄", display_symbol),
                ("価格", format_price(payload.price, display_symbol)),
                ("条件", mode_str),
                ("日時", dt_str),
            ]
        else:
            icon = "🟠"
            title_label = f"{icon}【TVシグナル：{action_upper}】"
            items_d = [
                ("銘柄", display_symbol),
                ("価格", format_price(payload.price, display_symbol)),
                ("理由", payload.reason or "Band"),
                ("日時", dt_str),
            ]

        content_d = f"```text\n{title_label}\n{align_lines(items_d)}\n```"

        if DISCORD_WEBHOOK_D:
            background_tasks.add_task(
                send_discord_webhook, DISCORD_WEBHOOK_D, {"content": content_d}
            )
        background_tasks.add_task(forward_to_mt5, mt5_payload_dict)

        return {
            "status": "success",
            "message": "TV signal processed (D + MT5)",
            "action": action_upper,
            "mt5_symbol": mt5_symbol,
        }

    return {"status": "ignored", "message": f"Action '{payload.action}' not handled"}


# ==============================================================================
# 2. MT5 EA 通知受信エンドポイント
#    - ENTRY           -> チャンネルC (DISCORD_WEBHOOK_C_URL) + DB保存
#    - CLOSE / SERVER_CLOSE -> チャンネルA (即時) & チャンネルB (成績カード)
#    - SKIP / ERROR    -> チャンネルE (運営監視用、未設定ならログのみ)
# ==============================================================================
@app.post("/mt5-notify")
async def handle_mt5_notify(payload: Mt5NotifyPayload, background_tasks: BackgroundTasks):
    evt = payload.event_type.upper()
    # MT5通知では証券会社の実銘柄をそのまま表示
    sym_disp = payload.symbol
    ts_str = (payload.timestamp_jst or get_jst_now_str()).replace(" (JST)", "")
    acc_str = payload.account or "-"
    rsn_str = payload.reason or "-"

    # --------------------------------------------------------------------------
    # 1. 新規エントリー実約定 (ENTRY) -> チャンネルC
    # --------------------------------------------------------------------------
    if evt == "ENTRY":
        act_clean = (payload.action or "BUY").upper()
        icon = "🟢" if act_clean == "BUY" else "🔴"

        # 後続の決済 (特にSERVER_CLOSE) 時にエントリー価格・時刻を復元できるようDB保存
        if payload.ticket and payload.ticket > 0 and payload.open_price and payload.open_price > 0:
            try:
                conn = sqlite3.connect(DB_PATH)
                cursor = conn.cursor()
                cursor.execute(
                    """
                    INSERT OR REPLACE INTO mt5_trades
                    (ticket, symbol, action, lot, open_price, entry_time, account)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        payload.ticket,
                        sym_disp,
                        act_clean,
                        payload.lot or 0.0,
                        payload.open_price,
                        ts_str,
                        acc_str,
                    ),
                )
                conn.commit()
                conn.close()
            except Exception as e:
                print(f"[WARN] mt5_trades 保存失敗: {e}")

        open_str = format_price(payload.open_price or 0.0, payload.symbol)

        items_c = [
            ("銘柄", sym_disp),
            ("口座", acc_str),
            ("ロット", f"{payload.lot:.2f}"),
            ("MT5約定", open_str),
            ("スプレッド", f"{payload.spread_pips:.1f} pips"),
            ("チケット", f"#{payload.ticket}"),
            ("日時", ts_str),
        ]
        content_c = f"```text\n{icon}【{act_clean} 実約定】\n{align_lines(items_c)}\n```"

        if DISCORD_WEBHOOK_C:
            background_tasks.add_task(
                send_discord_webhook, DISCORD_WEBHOOK_C, {"content": content_c}
            )
        return {"status": "success", "routed": "channel_C", "event_type": evt}

    # --------------------------------------------------------------------------
    # 2. 決済完了 / サーバー側決済検知 (CLOSE / SERVER_CLOSE) -> チャンネルA & B
    # --------------------------------------------------------------------------
    elif evt in ["CLOSE", "SERVER_CLOSE"]:
        # DBからエントリー時の情報を検索（SERVER_CLOSEはopen_price=0で届くため補完）
        db_info = None
        if payload.ticket and payload.ticket > 0:
            try:
                conn = sqlite3.connect(DB_PATH)
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT symbol, action, lot, open_price, entry_time FROM mt5_trades WHERE ticket = ?",
                    (payload.ticket,),
                )
                row = cursor.fetchone()
                if row:
                    db_info = {
                        "symbol": row[0],
                        "action": row[1],
                        "lot": row[2],
                        "open_price": row[3],
                        "entry_time": row[4],
                    }
                    cursor.execute("DELETE FROM mt5_trades WHERE ticket = ?", (payload.ticket,))
                    conn.commit()
                conn.close()
            except Exception as e:
                print(f"[WARN] mt5_trades 読込失敗: {e}")

        # 方向ラベル決定
        raw_act = (payload.action or "").upper()
        if db_info and db_info["action"]:
            pos_dir = db_info["action"]
        elif "BUY" in raw_act:
            pos_dir = "BUY"
        elif "SELL" in raw_act:
            pos_dir = "SELL"
        else:
            pos_dir = ""

        # エントリー価格・時刻の補完
        open_p = payload.open_price if (payload.open_price and payload.open_price > 0) else (db_info["open_price"] if db_info else 0.0)
        entry_t = db_info["entry_time"] if db_info else "-"
        close_p = payload.close_price or 0.0
        lot_val = payload.lot if (payload.lot and payload.lot > 0) else (db_info["lot"] if db_info else 0.0)

        profit_val = payload.profit_jpy or 0.0
        profit_str = f"+{profit_val:,.0f} 円" if profit_val > 0 else f"{profit_val:,.0f} 円"

        open_disp = format_price(open_p, payload.symbol) if open_p > 0 else "-"
        close_disp = format_price(close_p, payload.symbol) if close_p > 0 else "-"

        dir_suffix = f" {pos_dir}" if pos_dir else ""

        # チャンネルA: 決済即時通知
        title_a = f"🟠【決済完了{dir_suffix} (MT5)】" if evt == "CLOSE" else f"🟠【サーバー決済検知{dir_suffix} (MT5)】"
        items_a = [
            ("銘柄", sym_disp),
            ("決済価格", close_disp),
            ("実損益", profit_str),
            ("ロット", f"{lot_val:.2f}"),
            ("理由", rsn_str),
            ("口座", acc_str),
            ("日時", ts_str),
        ]
        content_a = f"```text\n{title_a}\n{align_lines(items_a)}\n```"

        # チャンネルB: トレード完了 成績カード (実損益)
        trophy = "🏆" if profit_val >= 0 else "⚠️"
        header_b = f"{trophy}【トレード完了{dir_suffix}】結果: {profit_str}\n----------------------------------"
        entry_val_b = f"{open_disp}（{entry_t}）" if open_p > 0 and entry_t != "-" else open_disp
        items_b = [
            ("銘柄", sym_disp),
            ("約定価格", entry_val_b),
            ("決済価格", f"{close_disp}（{ts_str}）"),
            ("ロット", f"{lot_val:.2f}"),
            ("決済理由", rsn_str),
            ("スプレッド", f"{payload.spread_pips:.1f} pips"),
            ("口座", acc_str),
        ]
        content_b = f"```text\n{header_b}\n{align_lines(items_b)}\n----------------------------------\n```"

        send_tasks = []
        if DISCORD_WEBHOOK_A:
            send_tasks.append((DISCORD_WEBHOOK_A, {"content": content_a}))
        if DISCORD_WEBHOOK_B:
            send_tasks.append((DISCORD_WEBHOOK_B, {"content": content_b}))

        if send_tasks:
            background_tasks.add_task(send_discord_sequence, send_tasks)

        return {"status": "success", "routed": "channel_A_and_B", "event_type": evt}

    # --------------------------------------------------------------------------
    # 3. 発注見送り (SKIP) / エラー (ERROR) -> チャンネルE (運営監視用)
    # --------------------------------------------------------------------------
    elif evt in ["SKIP", "ERROR"]:
        icon = "🟡" if evt == "SKIP" else "🚨"
        title_e = f"{icon}【MT5 {evt}】{sym_disp} ({payload.action or '-'})"
        items_e = [
            ("口座", acc_str),
            ("スプレッド", f"{payload.spread_pips:.1f} pips"),
            ("理由/詳細", rsn_str),
            ("チケット", f"#{payload.ticket}" if payload.ticket else "-"),
            ("日時", ts_str),
        ]
        content_e = f"```text\n{title_e}\n{align_lines(items_e)}\n```"
        print(f"[{evt}] {sym_disp} | {acc_str} | {rsn_str}")

        if DISCORD_WEBHOOK_E:
            background_tasks.add_task(
                send_discord_webhook, DISCORD_WEBHOOK_E, {"content": content_e}
            )
        return {"status": "success", "routed": "channel_E" if DISCORD_WEBHOOK_E else "log_only", "event_type": evt}

    return {"status": "ignored", "message": f"Unknown event_type: {payload.event_type}"}


@app.api_route("/", methods=["GET", "HEAD"])
def health_check():
    return {"status": "ok", "service": "TradingView & MT5 Relay Server v5.1.0"}


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", 8000))
    uvicorn.run("relay_server:app", host="0.0.0.0", port=port, reload=True)
