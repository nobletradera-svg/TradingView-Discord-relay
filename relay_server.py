import os
import re
import copy
import json
import asyncio
import sqlite3
import datetime
from typing import Optional, Union
from fastapi import FastAPI, Request, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import httpx

app = FastAPI(title="TradingView & MT5 Relay Server", version="5.15.0")

# ------------------------------------------------------------------------------
# 環境変数設定
# ------------------------------------------------------------------------------
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "MY_SECRET_KEY_2026_ADMIN")
DEFAULT_MAGIC = int(os.getenv("DEFAULT_MAGIC", "20260401"))

# GAS (Google Apps Script) Discord中継URL (設定時はRenderの429制限を回避して最優先で中継)
GAS_RELAY_URL = os.getenv("GAS_RELAY_URL", "").strip()

# D: TradingView シグナル速報専用 (Renderから送信、失敗時はMacへフォールバック)
DISCORD_WEBHOOK_D = os.getenv("DISCORD_WEBHOOK_D_URL", "")  # TV シグナル速報用

# E: 運営監視用 (パース失敗・認証拒否等、失敗時はMacへフォールバック)
DISCORD_WEBHOOK_E = os.getenv("DISCORD_WEBHOOK_E_URL", "")  # 運営監視用 (任意)

# 運営MT5への自動売買転送先
MT5_ENDPOINT_URL = os.getenv("MT5_ENDPOINT_URL", "")
DB_PATH = os.getenv("DB_PATH", "trades.db")

# Embedカラー (Discord用 10進数)
COLOR_SIGNAL_LIGHT_BLUE = 0x38BDF8  # 明るい水色 (D: TradingView速報)
COLOR_ERROR_SOFT_RED = 0xF87171     # 薄めの赤 (E: 異常通知用)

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
    return (symbol or "").replace("#", "")


def format_signal_label(action: str, trigger_mode: str = "", reason: str = "") -> str:
    """【シグナル】用の統一表記（例: 新規SELL：確定足 / 買い決済：Band）"""
    act = (action or "").upper()
    if act in ("BUY", "COUNTER_BUY"):
        base = "新規BUY"
        detail = "確定足" if trigger_mode == "confirmed" else ("リアルタイム" if trigger_mode else "")
    elif act in ("SELL", "COUNTER_SELL"):
        base = "新規SELL"
        detail = "確定足" if trigger_mode == "confirmed" else ("リアルタイム" if trigger_mode else "")
    elif act == "BUY_LIMIT":
        base = "指値BUY"
        detail = "確定足" if trigger_mode == "confirmed" else ("リアルタイム" if trigger_mode else "")
    elif act == "SELL_LIMIT":
        base = "指値SELL"
        detail = "確定足" if trigger_mode == "confirmed" else ("リアルタイム" if trigger_mode else "")
    elif act == "CLOSE_BUY":
        base = "買い決済"
        detail = (reason or "").strip()
        if detail == "-":
            detail = ""
    elif act == "CLOSE_SELL":
        base = "売り決済"
        detail = (reason or "").strip()
        if detail == "-":
            detail = ""
    elif act == "CLOSE_ALL":
        base = "全決済"
        detail = (reason or "").strip()
        if detail == "-":
            detail = ""
    else:
        base = act or "-"
        detail = ""
    return f"{base}：{detail}" if detail else base


def with_route_footer(payload: dict, channel: str, route_tag: str) -> dict:
    """チャンネルD速報のフッターに送信経路［GAS / Render / Bridge］を付与"""
    pl = copy.deepcopy(payload)
    if channel.upper() == "D" and isinstance(pl, dict):
        for emb in (pl.get("embeds") or []):
            if isinstance(emb, dict):
                footer = emb.get("footer")
                if isinstance(footer, dict) and str(footer.get("text", "")).startswith("配信元: TradingView"):
                    footer["text"] = f"配信元: TradingView［{route_tag}］"
    return pl


def get_mac_fallback_url() -> str:
    """MT5_ENDPOINT_URL (/mt5-webhook) から Mac側の /discord-fallback URL を組み立てる"""
    if not MT5_ENDPOINT_URL:
        return ""
    base = MT5_ENDPOINT_URL.rstrip("/")
    if base.endswith("/mt5-webhook"):
        base = base[: -len("/mt5-webhook")]
    return f"{base}/discord-fallback"


def init_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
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
    magic: Optional[int] = Field(default=0)
    code: Optional[Union[int, str]] = Field(default=None)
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
    """リアルタイム受信時刻 (JST 日本標準時) を取得（ハイフン区切り）"""
    now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9)))
    return now.strftime("%Y-%m-%d %H:%M:%S")


SEP = "\u2002" + "-" * 34  # 先頭にエンスペース(\u2002)1文字＋ハイフン34本


def fmt_brackets(items: list[tuple[str, str]]) -> str:
    """【項目名】値 の形式で統一整形"""
    return "\n".join(f"【{label}】{val}" for label, val in items)


def fmt_card_desc(title: str, items: list[tuple[str, str]]) -> str:
    """タイトルと項目リストを区切り線で上下に挟んで整形"""
    return f"{title}\n{SEP}\n{fmt_brackets(items)}\n{SEP}"


async def request_mac_fallback(channel: str, payload: dict, fail_reason: str):
    """RenderからのDiscord送信が失敗した際、Macローカルブリッジへ代理送信を依頼"""
    fallback_url = get_mac_fallback_url()
    if not fallback_url:
        print(f"[WARN] Mac代理送信URL未設定のためフォールバック不可 (ch={channel})")
        return
    body = {
        "secret": WEBHOOK_SECRET,
        "channel": channel,
        "payload": payload,
        "fail_reason": fail_reason,
        "failed_at_jst": get_jst_now_str(),
    }
    async with httpx.AsyncClient() as client:
        try:
            res = await client.post(fallback_url, json=body, timeout=5.0)
            print(f"[FALLBACK] Mac代理送信依頼完了 (ch={channel}, code={res.status_code})")
        except Exception as e:
            print(f"[ERROR] Mac代理送信依頼失敗 (ch={channel}): {e}")


async def send_via_gas(url: str, payload: dict, channel: str) -> tuple[bool, str]:
    """GAS (Google Apps Script) 経由でDiscordへ送信（Render共有IPの429制限を回避）"""
    if not GAS_RELAY_URL:
        return False, "GAS_RELAY_URL未設定"
    body = {
        "secret": WEBHOOK_SECRET,
        "webhook_url": url,
        "channel": channel,
        "payload": payload,
    }
    # GASウェブアプリはPOST時に302リダイレクトを返すことがあるため follow_redirects=True が必須
    async with httpx.AsyncClient(follow_redirects=True) as client:
        try:
            res = await client.post(GAS_RELAY_URL, json=body, timeout=10.0)
            if res.status_code != 200:
                return False, f"GAS HTTP {res.status_code}"
            try:
                data = res.json()
            except Exception:
                return False, "GAS応答JSON解析失敗"
            if data.get("status") == "ok":
                print(f"[GAS] チャンネル{channel} 中継送信成功 (Discord code={data.get('code')})")
                return True, ""
            return False, f"GAS中継エラー: {data.get('message') or data.get('code') or 'unknown'}"
        except Exception as e:
            return False, f"GAS通信例外: {type(e).__name__}"


async def send_discord_with_fallback(url: str, payload: dict, channel: str):
    """Discordへ送信（GAS設定時はGAS最優先 -> 失敗時はRender直接 -> 最終手段としてMac代理送信）"""
    if not url:
        await request_mac_fallback(channel, payload, "Render側Webhook URL未設定")
        return

    if GAS_RELAY_URL:
        gas_payload = with_route_footer(payload, channel, "GAS")
        gas_ok, gas_err = await send_via_gas(url, gas_payload, channel)
        if gas_ok:
            return
        print(f"[WARN] {gas_err} (ch={channel}) -> Render直接送信へフォールバック")

    render_payload = with_route_footer(payload, channel, "Render")
    max_retries = 2
    last_error = "不明なエラー"
    async with httpx.AsyncClient() as client:
        for attempt in range(1, max_retries + 1):
            try:
                res = await client.post(url, json=render_payload, timeout=8.0)
                if res.status_code == 429:
                    retry_after_raw = res.headers.get("Retry-After", "3")
                    try:
                        wait_sec = float(retry_after_raw)
                    except ValueError:
                        wait_sec = 3.0
                    if wait_sec > 15.0:
                        last_error = f"Discord 429 制限 ({wait_sec:.0f}s)"
                        print(f"[ERROR] {last_error} -> Macへ代理送信依頼")
                        await request_mac_fallback(channel, payload, last_error)
                        return
                    wait_sec = max(wait_sec, 1.5)
                    print(f"[WARN] Discord 429 ({attempt}/{max_retries}) -> {wait_sec:.1f}秒待機")
                    await asyncio.sleep(wait_sec)
                    last_error = f"Discord 429 ({wait_sec:.1f}s)"
                    continue
                elif res.status_code >= 400:
                    last_error = f"Discord HTTP {res.status_code}"
                    print(f"[ERROR] {last_error}: {res.text}")
                    await request_mac_fallback(channel, payload, last_error)
                    return
                return  # 成功
            except Exception as e:
                last_error = f"通信例外: {type(e).__name__}"
                print(f"[ERROR] Discord送信失敗 ({attempt}/{max_retries}): {e}")
                if attempt < max_retries:
                    await asyncio.sleep(1.5)

    await request_mac_fallback(channel, payload, last_error)


async def notify_mt5_forward_failure(payload_dict: dict, err_detail: str):
    """Render -> PC(MT5ブリッジ) 転送失敗時にチャンネルEへ即時通知"""
    disp_sym = payload_dict.get("tv_display_symbol") or payload_dict.get("symbol") or "-"
    act_u = (payload_dict.get("action") or "-").upper()
    t_mode = payload_dict.get("trigger_mode") or "confirmed"
    rsn_v = payload_dict.get("reason") or "Band"
    sig_label = format_signal_label(act_u, t_mode, rsn_v)

    price_v = float(payload_dict.get("price") or 0.0)
    price_str = format_price(price_v, disp_sym) if price_v > 0 else "-"
    ts_jst = payload_dict.get("tv_received_jst") or get_jst_now_str()
    ts_hms = ts_jst.split(" ")[-1]
    magic_v = int(payload_dict.get("magic") or 0)
    code_disp = str(magic_v if magic_v > 0 else DEFAULT_MAGIC)

    sym_line = f"{disp_sym} / {price_str}（TV受信：{ts_hms}）" if price_str != "-" else f"{disp_sym}（TV受信：{ts_hms}）"

    items_err = [
        ("通知結果", "PC：❌ 　EA：❌ 　MT5：❌"),
        ("シグナル", sig_label),
        ("銘柄", sym_line),
        ("発生時刻", ts_jst),
        ("確認先", "PCの稼働状態・ngrok・Bridge"),
        ("原因", err_detail),
        ("Code", code_disp),
    ]
    err_payload = {
        "embeds": [
            {
                "description": fmt_card_desc("🚨【自動売買：失敗】PC側の未受信", items_err),
                "color": COLOR_ERROR_SOFT_RED,
                "footer": {"text": "運営監視"},
            }
        ]
    }
    await send_discord_with_fallback(DISCORD_WEBHOOK_E, err_payload, "E")


async def forward_to_mt5(payload_dict: dict):
    if not MT5_ENDPOINT_URL:
        print("[INFO] MT5連携URLが未設定のため、MT5転送はスキップされました。")
        return
    err_detail = None
    async with httpx.AsyncClient() as client:
        try:
            res = await client.post(MT5_ENDPOINT_URL, json=payload_dict, timeout=5.0)
            if res.status_code >= 400:
                if res.status_code == 502:
                    err_detail = "HTTP 502\n（ngrokは稼働中だがPC側ブリッジが停止）"
                elif res.status_code == 404:
                    err_detail = "HTTP 404\n（ngrokのURL切れ・転送先不一致）"
                else:
                    err_detail = f"HTTP {res.status_code}\n（PC側応答エラー）"
                print(f"[ERROR] MT5転送失敗: {err_detail}")
            else:
                print(f"[MT5] 転送成功 応答コード: {res.status_code}")
        except httpx.TimeoutException:
            err_detail = "応答なし\n（タイムアウト：PCスリープや回線不調）"
            print(f"[ERROR] MT5転送失敗: {err_detail}")
        except httpx.ConnectError:
            err_detail = "接続不可\n（ngrok停止やURL不一致）"
            print(f"[ERROR] MT5転送失敗: {err_detail}")
        except Exception as e:
            err_detail = f"{type(e).__name__}\n（{str(e)[:80]}）"
            print(f"[ERROR] MT5転送失敗: {err_detail}")

    if err_detail:
        await notify_mt5_forward_failure(payload_dict, err_detail)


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

        magic_match = re.search(r'(?:magic|code)["\':\s=]+([0-9]+)', body_text, re.IGNORECASE)
        magic = int(magic_match.group(1)) if magic_match else 0

        return {
            "secret": secret,
            "action": action,
            "symbol": symbol,
            "price": price,
            "reason": reason,
            "magic": magic,
            "trigger_mode": "realtime" if "リアルタイム" in body_text else "confirmed",
        }
    except Exception as e:
        print(f"[WARN] テキスト抽出失敗: {e}")
        return None


def resolve_magic(payload: AlertPayload) -> int:
    """AlertPayload から magic 番号を安全に解決（未指定時は 0）"""
    if payload.magic and payload.magic > 0:
        return int(payload.magic)
    if payload.code is not None:
        try:
            c_int = int(str(payload.code).strip())
            if c_int > 0:
                return c_int
        except ValueError:
            pass
    return 0


# ==============================================================================
# 1. TradingView Webhook 受信エンドポイント
#    - 運営MT5への転送 (MT5_ENDPOINT_URL) ※TV受信時刻・magicを付与
#    - チャンネルD (DISCORD_WEBHOOK_D_URL) へシグナル速報送信（失敗時はMac代理送信）
# ==============================================================================
@app.post("/webhook")
async def handle_webhook(request: Request, background_tasks: BackgroundTasks):
    body_bytes = await request.body()
    body_text = body_bytes.decode("utf-8").strip()

    payload_dict = None

    try:
        raw_json = json.loads(body_text)
        if isinstance(raw_json, dict):
            payload_dict = raw_json
    except Exception:
        pass

    if not payload_dict:
        extracted = parse_raw_text_payload(body_text)
        if extracted:
            payload_dict = extracted

    if not payload_dict or "action" not in payload_dict or "symbol" not in payload_dict:
        dt_now = get_jst_now_str()
        items_err = [
            ("受信日時", dt_now),
            ("エラー", "JSON/テキスト解析不能"),
            ("受信内容", body_text[:200]),
        ]
        err_payload = {
            "embeds": [
                {
                    "description": fmt_card_desc("⚠️【緊急通知】TV Webhookパース失敗", items_err),
                    "color": COLOR_ERROR_SOFT_RED,
                    "footer": {"text": "運営監視"},
                }
            ]
        }
        print(f"[ERROR] Webhookパース失敗: {body_text}")
        background_tasks.add_task(
            send_discord_with_fallback, DISCORD_WEBHOOK_E, err_payload, "E"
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

    if WEBHOOK_SECRET and payload.secret != WEBHOOK_SECRET:
        dt_now = get_jst_now_str()
        print(f"[SECURITY] 認証キー不一致で拒否: 届いたキー='{payload.secret}'")
        items_sec = [
            ("受信日時", dt_now),
            ("届いたキー", f"'{payload.secret}'"),
            ("銘柄/方向", f"{payload.symbol} / {payload.action}"),
        ]
        sec_payload = {
            "embeds": [
                {
                    "description": fmt_card_desc("🚨【セキュリティ拒否】TV 認証キー不一致", items_sec),
                    "color": COLOR_ERROR_SOFT_RED,
                    "footer": {"text": "運営監視"},
                }
            ]
        }
        background_tasks.add_task(
            send_discord_with_fallback, DISCORD_WEBHOOK_E, sec_payload, "E"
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

    magic_val = resolve_magic(payload)
    code_disp = str(magic_val if magic_val > 0 else DEFAULT_MAGIC)

    mt5_symbol = convert_symbol_for_mt5(payload.symbol)
    mt5_payload_dict = payload.model_dump()
    mt5_payload_dict["symbol"] = mt5_symbol
    mt5_payload_dict["magic"] = magic_val
    mt5_payload_dict["tv_received_jst"] = dt_str
    mt5_payload_dict["tv_display_symbol"] = format_display_symbol(payload.symbol)

    display_symbol = format_display_symbol(payload.symbol)

    is_entry = action_upper in ["BUY", "SELL", "COUNTER_BUY", "COUNTER_SELL"]
    is_exit = action_upper in ["CLOSE_BUY", "CLOSE_SELL", "CLOSE_ALL"]

    if is_entry or is_exit:
        price_with_dt = f"{format_price(payload.price, display_symbol)}（{dt_str}）"
        if is_entry:
            act_clean = "BUY" if "BUY" in action_upper else "SELL"
            title_label = f"📡【TradingView:{act_clean}】"
            items_d = [
                ("銘柄", display_symbol),
                ("価格", price_with_dt),
                ("条件", mode_str),
                ("Code", code_disp),
            ]
        else:
            title_label = f"📡【TradingView:{action_upper}】"
            items_d = [
                ("銘柄", display_symbol),
                ("価格", price_with_dt),
                ("決済理由", payload.reason or "Band"),
                ("Code", code_disp),
            ]

        discord_payload_d = {
            "embeds": [
                {
                    "description": fmt_card_desc(title_label, items_d),
                    "color": COLOR_SIGNAL_LIGHT_BLUE,
                    "footer": {"text": "配信元: TradingView"},
                }
            ]
        }

        # チャンネルDはRenderから送信（失敗時はMac側へ代理送信依頼）
        background_tasks.add_task(
            send_discord_with_fallback, DISCORD_WEBHOOK_D, discord_payload_d, "D"
        )
        background_tasks.add_task(forward_to_mt5, mt5_payload_dict)

        return {
            "status": "success",
            "message": "TV signal processed (D + MT5)",
            "action": action_upper,
            "mt5_symbol": mt5_symbol,
            "magic": magic_val,
        }

    return {"status": "ignored", "message": f"Action '{payload.action}' not handled"}


# ==============================================================================
# 2. MT5 EA 通知受信エンドポイント（フェーズ2ではMacローカルブリッジが担当）
# ==============================================================================
@app.post("/mt5-notify")
async def handle_mt5_notify(payload: Mt5NotifyPayload):
    print(f"[INFO] /mt5-notify 受信 (Phase2ではMac側へ送信推奨): {payload.event_type} {payload.symbol}")
    return {"status": "ok", "note": "Phase2: Discord notify is handled by local bridge"}


@app.api_route("/", methods=["GET", "HEAD"])
def health_check():
    return {"status": "ok", "service": "TradingView & MT5 Relay Server v5.15.0"}


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", 8000))
    uvicorn.run("relay_server:app", host="0.0.0.0", port=port, reload=True)
