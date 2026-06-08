# ═══════════════════════════════════════
# PART 1 — imports + config + logging + locks
# ═══════════════════════════════════════
import os, re, json, asyncio, aiohttp, base64, random, logging, threading, time
import pytz
from datetime import datetime, timedelta
from typing import List, Tuple, Optional
from urllib.parse import urlparse
from flask import Flask, Response
from logging.handlers import RotatingFileHandler

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    filters, ContextTypes, CallbackQueryHandler
)

# ─── لاگ پیشرفته ───
LOG_FILE = "bot.log"
file_handler = RotatingFileHandler(LOG_FILE, maxBytes=500_000, backupCount=2, encoding='utf-8')
file_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    handlers=[logging.StreamHandler(), file_handler]
)
logger = logging.getLogger(__name__)

# ─── تنظیمات اصلی ───
TOKEN        = os.environ.get("BOT_TOKEN")
BOT_USERNAME = "@ConfigggCollectorBot"
ADMIN_ID     = int(os.environ.get("ADMIN_ID", "8136134031"))
CHANNEL_ID   = "@Configcollecter"
BASE_URL     = os.environ.get("RAILWAY_PUBLIC_DOMAIN",
               os.environ.get("REPLIT_DOMAIN", "your-domain.up.railway.app"))
AI_API_KEY   = os.environ.get("AI_API_KEY", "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")

STATS_FILE       = "stats.json"
USER_LIMITS_FILE = "user_limits.json"
REFERRALS_FILE   = "referrals.json"
GROUP_LIST_FILE  = "group_list.json"
SETTINGS_FILE    = "settings.json"
SOURCES_FILE     = "sources.json"

# ─── کش در حافظه (با پشتیبانی Thread-Safe) ───
_CONFIG_CACHE: List[str] = []
_CACHE_TIME: float = 0.0
CACHE_TTL_SECONDS = 2400  # ۴۰ دقیقه
_cache_lock = threading.Lock()
_db_lock = threading.Lock()

def get_cached_configs() -> List[str]:
    with _cache_lock:
        if _CONFIG_CACHE and (time.monotonic() - _CACHE_TIME) < CACHE_TTL_SECONDS:
            return list(_CONFIG_CACHE)
        return []

def set_cached_configs(configs: List[str]):
    with _cache_lock:
        global _CONFIG_CACHE, _CACHE_TIME
        _CONFIG_CACHE = list(configs)
        _CACHE_TIME = time.monotonic()
        logger.info(f"Cache updated: {len(configs)} configs")
# ═══════════════════════════════════════
# PART 2 — LightDB + StatsDB (Thread-Safe)
# ═══════════════════════════════════════
class LightDB:
    @staticmethod
    def load(file_name, default):
        with _db_lock:
            if os.path.exists(file_name):
                try:
                    with open(file_name, 'r', encoding='utf-8') as f:
                        return json.load(f)
                except:
                    return default
            return default

    @staticmethod
    def save(file_name, data):
        with _db_lock:
            try:
                with open(file_name, 'w', encoding='utf-8') as f:
                    json.dump(data, f, indent=2, ensure_ascii=False)
            except Exception as e:
                logger.error(f"Error saving {file_name}: {e}")

def get_settings() -> dict:
    return LightDB.load(SETTINGS_FILE, {
        "channel_interval": 3600,
        "group_interval": 10800
    })

class StatsDB:
    def __init__(self):
        self.data = LightDB.load(STATS_FILE, {
            "users": {}, "total_requests": 0,
            "total_configs": 0, "total_errors": 0, "daily_history": {}
        })

    def update_user(self, user_id, username, first_name, configs, success=1, fail=0):
        uid = str(user_id)
        if uid not in self.data["users"]:
            self.data["users"][uid] = {
                "username": username, "first_name": first_name,
                "requests": 0, "configs": 0, "success": 0, "fail": 0
            }
        u = self.data["users"][uid]
        u["username"]   = username
        u["first_name"] = first_name
        u["requests"]  += 1
        u["configs"]   += configs
        u["success"]   += success
        u["fail"]      += fail
        self.data["total_requests"] += 1
        self.data["total_configs"]  += configs
        self.data["total_errors"]   += fail
        today = datetime.now(pytz.timezone('Asia/Tehran')).strftime('%Y-%m-%d')
        self.data["daily_history"][today] = self.data["daily_history"].get(today, 0) + 1
        LightDB.save(STATS_FILE, self.data)

    def get_user(self, user_id):
        return self.data["users"].get(str(user_id), {
            "username": "Unknown", "first_name": "",
            "requests": 0, "configs": 0, "success": 0, "fail": 0
        })

    def get_global(self):
        return {
            "total_users":    len(self.data.get("users", {})),
            "total_requests": self.data.get("total_requests", 0),
            "total_configs":  self.data.get("total_configs", 0),
            "total_errors":   self.data.get("total_errors", 0)
        }

    def get_all_users(self):
        return self.data.get("users", {})

stats_db = StatsDB()
# ═══════════════════════════════════════
# PART 3 — ALL_SOURCES & Dynamic Sources
# ═══════════════════════════════════════
ALL_SOURCES = [
    "https://raw.githubusercontent.com/masir-sefid/Sub/main/@Masir_Sefid.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-config/main/Sub1.txt",
    "https://raw.githubusercontent.com/ebrasha/free-v2ray-public-list/refs/heads/main/V2Ray-Config-By-EbraSha.txt",
    "https://raw.githubusercontent.com/ALIILAPRO/v2rayNG-Config/main/sub.txt",
    "https://raw.githubusercontent.com/kasesm/Free-Config/refs/heads/main/vless_raw.txt",
    "https://raw.githubusercontent.com/liMilCo/v2r/main/sub/2.txt",
    "https://raw.githubusercontent.com/PTechCommunity/PTechV2RayConfig/main/AllConfig",
    "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/sub/sub_merge.txt",
    "https://raw.githubusercontent.com/yebekhe/TelegramV2rayCollector/main/subs/mix",
    "https://raw.githubusercontent.com/morteza-jeddi/V2Ray-Configs/main/merged.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Subscribes/sub1.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Subscribes/sub2.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Subscribes/sub3.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Subscribes/sub4.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Subscribes/sub5.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Protocols/vless.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Protocols/vmess.txt",
    "https://raw.githubusercontent.com/SoliSpirit/SolVPN/main/Protocols/trojan.txt",
    "https://raw.githubusercontent.com/V2RAYCONFIGSPOOL/V2RAY_SUB/main/v2ray_configs_no1.txt",
    "https://raw.githubusercontent.com/iboxz/free-v2ray-collector/main/main/mix.txt",
    "https://raw.githubusercontent.com/FLAT447/v2ray-lists/main/v2ray.txt",
    "https://raw.githubusercontent.com/FLAT447/v2ray-lists/main/vless.txt",
    "https://raw.githubusercontent.com/FLAT447/v2ray-lists/main/vmess.txt",
    "https://raw.githubusercontent.com/FLAT447/v2ray-lists/main/trojan.txt",
    "https://raw.githubusercontent.com/FLAT447/v2ray-lists/main/ss.txt",
    "https://raw.githubusercontent.com/FLAT447/v2ray-lists/main/hysteria2.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub2.txt",
    "https://raw.githubusercontent.com/barry-far/V2ray-Config/main/Sub3.txt",
    "https://raw.githubusercontent.com/MohammadBahemmat/V2ray-Collector/main/subscriptions/all.txt",
    "https://raw.githubusercontent.com/MohammadBahemmat/V2ray-Collector/main/subscriptions/vless.txt",
    "https://raw.githubusercontent.com/MohammadBahemmat/V2ray-Collector/main/subscriptions/vmess.txt",
    "https://raw.githubusercontent.com/MohammadBahemmat/V2ray-Collector/main/subscriptions/trojan.txt",
    "https://raw.githubusercontent.com/Pawdroid/Free-servers/main/sub",
    "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list.txt",
    "https://raw.githubusercontent.com/freefq/free/master/v2",
    "https://raw.githubusercontent.com/aiboboxx/v2rayfree/main/v2",
    "https://raw.githubusercontent.com/mfuu/v2ray/master/v2ray.txt",
    "https://raw.githubusercontent.com/Leon406/SubCrawler/master/sub/share/vless",
    "https://raw.githubusercontent.com/Leon406/SubCrawler/master/sub/share/all3",
    "https://raw.githubusercontent.com/w1770946466/Auto_proxy/main/Long_term_subscription1",
    "https://raw.githubusercontent.com/w1770946466/Auto_proxy/main/Long_term_subscription2",
    "https://raw.githubusercontent.com/w1770946466/Auto_proxy/main/Long_term_subscription3",
    "https://raw.githubusercontent.com/w1770946466/Auto_proxy/main/Long_term_subscription4",
    "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/v2ray.txt",
    "https://raw.githubusercontent.com/tbbatbb/Proxy/master/dist/v2ray.config.txt",
    "https://raw.githubusercontent.com/vveg26/chromego_merge/main/sub/merged_proxies_new.txt",
    "https://raw.githubusercontent.com/ts-sf/fly/main/v2",
]

def load_sources() -> List[str]:
    data = LightDB.load(SOURCES_FILE, {"extra_sources": []})
    return ALL_SOURCES + data.get("extra_sources", [])

def add_extra_source(url: str) -> bool:
    data = LightDB.load(SOURCES_FILE, {"extra_sources": []})
    if url in data["extra_sources"]:
        return False
    data["extra_sources"].append(url)
    LightDB.save(SOURCES_FILE, data)
    return True

def remove_extra_source(url: str) -> bool:
    data = LightDB.load(SOURCES_FILE, {"extra_sources": []})
    if url not in data["extra_sources"]:
        return False
    data["extra_sources"].remove(url)
    LightDB.save(SOURCES_FILE, data)
    return True
# ═══════════════════════════════════════
# PART 4 — extract + fetch + cache logic
# ═══════════════════════════════════════
def extract_all_links(text: str, protocol_filter: str = "all") -> List[str]:
    lines = text.replace('\r', '\n').split('\n')
    links = []
    all_protocols = ('vless://', 'vmess://', 'trojan://', 'ss://', 'hysteria2://', 'tuic://')
    if protocol_filter == "all":
        protocols = all_protocols
    else:
        protocols = (f"{protocol_filter}://",)
    for line in lines:
        line = line.strip()
        if not line:
            continue
        for p in protocols:
            if p in line:
                pos = line.find(p)
                end = pos
                while end < len(line) and line[end] not in ' \t\n\r,)]}':
                    end += 1
                links.append(line[pos:end])
    return list(dict.fromkeys(links))

async def fetch_text(session, url):
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as resp:
            if resp.status == 200:
                return await resp.text(), None
            return None, f"Status {resp.status}"
    except Exception as e:
        return None, str(e)

async def process_source(session, url, protocol_filter="all"):
    content, err = await fetch_text(session, url)
    if err or not content:
        return []
    if re.match(r'^[A-Za-z0-9+/= \t\n\r]+$', content.strip()):
        try:
            content = base64.b64decode(content.strip()).decode('utf-8')
        except:
            pass
    return extract_all_links(content, protocol_filter)

async def collect_all_configs(session, sources, progress_callback=None, protocol_filter="all"):
    all_configs, success, fail = [], 0, 0
    total = len(sources)
    for idx, src in enumerate(sources, 1):
        try:
            configs = await asyncio.wait_for(
                process_source(session, src, protocol_filter), timeout=9.0
            )
            success += 1
            all_configs.extend(configs)
        except:
            fail += 1
        if progress_callback and idx % 3 == 0:
            try:
                await progress_callback(f"🔄 {idx}/{total} | ✅{success} ❌{fail}")
            except:
                pass
    return list(dict.fromkeys(all_configs)), success, fail

async def refresh_cache_if_needed() -> List[str]:
    cached = get_cached_configs()
    if cached:
        return cached
    logger.info("Cache miss — fetching live configs...")
    async with aiohttp.ClientSession() as session:
        configs, _, _ = await collect_all_configs(session, load_sources()[:8])
    if configs:
        set_cached_configs(configs)
    return configs

def build_custom_json(configs):
    tz = pytz.timezone('Asia/Tehran')
    return json.dumps({
        "configs": configs,
        "count": len(configs),
        "generated_at": datetime.now(tz).strftime("%Y-%m-%d %H:%M:%S"),
        "source": BOT_USERNAME
    }, indent=2, ensure_ascii=False)
# ═══════════════════════════════════════
# PART 5 — limits + referrals
# ═══════════════════════════════════════
def load_referrals():
    return LightDB.load(REFERRALS_FILE, {"referrals": {}, "bonus": {}})

def save_referrals(data):
    LightDB.save(REFERRALS_FILE, data)

def check_user_limit(user_id):
    if user_id == ADMIN_ID:
        return True, "VIP"
    limits = LightDB.load(USER_LIMITS_FILE, {"vip_users": [], "usage": {}, "last_reset": ""})
    today = datetime.now(pytz.timezone('Asia/Tehran')).strftime('%Y-%m-%d')
    if limits.get("last_reset") != today:
        limits["usage"] = {}
        limits["last_reset"] = today
        LightDB.save(USER_LIMITS_FILE, limits)
    uid = str(user_id)
    if uid in limits["vip_users"]:
        return True, "VIP"
    refs = load_referrals()
    bonus = refs["bonus"].get(uid, 0)
    daily_limit = 3 + bonus
    current_usage = limits["usage"].get(uid, 0)
    remaining = daily_limit - current_usage
    if remaining <= 0:
        return False, f"🛑 به سقف روزانه ({daily_limit} فایل) رسیدید.\n⏳ ریست در ساعت ۰۰:۰۰"
    return True, str(remaining)

def increment_user_usage(user_id):
    if user_id == ADMIN_ID:
        return
    limits = LightDB.load(USER_LIMITS_FILE, {"vip_users": [], "usage": {}, "last_reset": ""})
    uid = str(user_id)
    limits["usage"][uid] = limits["usage"].get(uid, 0) + 1
    LightDB.save(USER_LIMITS_FILE, limits)
# ═══════════════════════════════════════
# PART 6 — VIP + myid + invite
# ═══════════════════════════════════════
async def make_vip(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    if not context.args:
        await update.message.reply_text("❌ فرمت: /makevip [user_id]"); return
    target_uid = context.args[0]
    limits = LightDB.load(USER_LIMITS_FILE, {"vip_users": [], "usage": {}, "last_reset": ""})
    if target_uid not in limits["vip_users"]:
        limits["vip_users"].append(target_uid)
        LightDB.save(USER_LIMITS_FILE, limits)
    logger.info(f"Admin added VIP: {target_uid}")
    await update.message.reply_text(f"✅ کاربر <code>{target_uid}</code> VIP شد.", parse_mode='HTML')

async def unvip(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    if not context.args:
        await update.message.reply_text("❌ فرمت: /unvip [user_id]"); return
    target_uid = context.args[0]
    limits = LightDB.load(USER_LIMITS_FILE, {"vip_users": [], "usage": {}, "last_reset": ""})
    if target_uid in limits["vip_users"]:
        limits["vip_users"].remove(target_uid)
        LightDB.save(USER_LIMITS_FILE, limits)
    logger.info(f"Admin removed VIP: {target_uid}")
    await update.message.reply_text(f"✅ کاربر <code>{target_uid}</code> از VIP حذف شد.", parse_mode='HTML')

async def viplist(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    limits = LightDB.load(USER_LIMITS_FILE, {"vip_users": []})
    vips = limits.get("vip_users", [])
    msg = "🏆 <b>کاربران VIP:</b>\n" + ("\n".join([f"• <code>{v}</code>" for v in vips]) or "ندارد")
    await update.message.reply_text(msg, parse_mode='HTML')

async def myid_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    username = f"@{user.username}" if user.username else "ندارد"
    await update.message.reply_text(
        f"🆔 آیدی عددی شما: <code>{user.id}</code>\n👤 یوزرنیم: {username}",
        parse_mode='HTML'
    )

async def invite_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    uid = str(user.id)
    bot_info = await context.bot.get_me()
    link = f"https://t.me/{bot_info.username}?start=ref_{user.id}"
    refs = load_referrals()
    count = len(refs["referrals"].get(uid, []))
    bonus = refs["bonus"].get(uid, 0)
    await update.message.reply_text(
        f"🎁 <b>لینک دعوت شما:</b>\n<code>{link}</code>\n\n"
        f"👥 دعوت‌های موفق: <b>{count}</b>\n"
        f"💡 بونوس: <b>+{bonus}</b> فایل در روز",
        parse_mode='HTML'
    )

async def logs_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    if os.path.exists(LOG_FILE):
        with open(LOG_FILE, 'rb') as f:
            await context.bot.send_document(chat_id=ADMIN_ID, document=f, filename="bot.log",
                                            caption="📋 فایل لاگ ربات")
    else:
        await update.message.reply_text("❌ فایل لاگ وجود ندارد.")
# ═══════════════════════════════════════
# PART 7 — /start
# ═══════════════════════════════════════
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    uid = user.id
    username = user.username or user.first_name or str(uid)

    if context.args and context.args[0].startswith("ref_"):
        try:
            referrer_id = str(context.args[0].split("ref_")[1])
            if referrer_id != str(uid):
                refs = load_referrals()
                if str(uid) not in refs["referrals"].get(referrer_id, []):
                    refs["referrals"].setdefault(referrer_id, []).append(str(uid))
                    refs["bonus"][referrer_id] = refs["bonus"].get(referrer_id, 0) + 1
                    save_referrals(refs)
                    logger.info(f"Referral: {uid} invited by {referrer_id}")
                    try:
                        await context.bot.send_message(
                            chat_id=int(referrer_id),
                            text=f"🎉 یک نفر با لینک دعوت شما ربات را استارت کرد!\n"
                                 f"💡 بونوس: +{refs['bonus'][referrer_id]} فایل در روز"
                        )
                    except:
                        pass
        except:
            pass

    stats_db.update_user(uid, username, user.first_name or "", 0, 0, 0)
    g = stats_db.get_global()
    allowed, status = check_user_limit(uid)
    remaining_text = "♾ نامحدود (VIP)" if status == "VIP" else f"{status} فایل باقی‌مانده امروز"
    vip_badge = "💎 VIP" if status == "VIP" else "👤 عادی"
    cached = get_cached_configs()
    cache_status = f"✅ {len(cached)} کانفیگ در کش" if cached else "⏳ کش خالی"

    text = (
        "✨ <b>ربات Config Collector</b> ✨\n"
        "━━━━━━━━━━━━━━━━━━━\n"
        "🤖 جمع‌آوری خودکار کانفیگ V2Ray از منابع GitHub\n\n"
        f"👥 <b>کاربران:</b> <code>{g['total_users']}</code>\n"
        f"📦 <b>کانفیگ‌های ارسالی:</b> <code>{g['total_configs']}</code>\n"
        f"🏷 <b>نوع حساب:</b> {vip_badge}\n"
        f"🎯 <b>وضعیت:</b> {remaining_text}\n"
        f"💾 <b>کش:</b> {cache_status}\n"
        "━━━━━━━━━━━━━━━━━━━\n"
        f"🚀 {BOT_USERNAME}"
    )
    keyboard = [
        [
            InlineKeyboardButton("📦 دریافت همه کانفیگ‌ها", callback_data="get_all"),
            InlineKeyboardButton("🌐 لحظه‌ای (همه منابع)", callback_data="get_all_live")
        ],
        [
            InlineKeyboardButton("🎲 کانفیگ تصادفی",    callback_data="lucky"),
            InlineKeyboardButton("📊 آمار من",           callback_data="stats_self"),
        ],
        [
            InlineKeyboardButton("🏆 آمار کل",           callback_data="stats_top"),
            InlineKeyboardButton("🤖 هوش مصنوعی",        callback_data="ask_ai"),
        ],
        [
            InlineKeyboardButton("🔗 لینک سابسکریپشن",   callback_data="my_sub"),
            InlineKeyboardButton("🏓 تست پینگ",          callback_data="ping_test"),
        ],
        [
            InlineKeyboardButton("🎁 دعوت دوستان",       callback_data="invite"),
            InlineKeyboardButton("🔍 فیلتر پروتکل",      callback_data="filter_proto"),
        ],
        [InlineKeyboardButton("❓ راهنما",               callback_data="help_menu")],
    ]
    msg = update.callback_query.message if update.callback_query else update.message
    await msg.reply_text(text, parse_mode='HTML', reply_markup=InlineKeyboardMarkup(keyboard))
# ═══════════════════════════════════════
# PART 8 — help + health + ask + stats + mysub
# ═══════════════════════════════════════
async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text = (
        "📖 <b>راهنمای ربات</b>\n"
        "━━━━━━━━━━━━━━━━━━━\n\n"
        "📦 <b>دریافت همه کانفیگ‌ها:</b> استفاده از کش (سریع)\n"
        "🌐 <b>دریافت لحظه‌ای:</b> جستجوی زنده در تمام منابع\n"
        "🎲 <b>کانفیگ تصادفی:</b> یک کانفیگ سریع آماده\n"
        "🔍 <b>فیلتر پروتکل:</b> فقط vless، vmess و...\n"
        "🔗 <b>سابسکریپشن:</b> لینک شخصی برای کلاینت‌ها\n"
        "🏓 <b>تست پینگ:</b> پینگ HTTP ساده\n"
        "🤖 <b>هوش مصنوعی:</b> /ask [سوال]\n"
        "🎁 <b>دعوت:</b> /invite — بونوس فایل روزانه\n\n"
        "━━━━━━━━━━━━━━━━━━━\n"
        "⚠️ عادی: ۳ فایل/روز + بونوس دعوت | VIP: نامحدود"
    )
    msg = update.callback_query.message if update.callback_query else update.message
    await msg.reply_text(text, parse_mode='HTML')

async def health_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    try:
        import psutil
        cpu = psutil.cpu_percent(interval=0.5)
        ram = psutil.virtual_memory()
        def bar(p):
            f = int(p / 10)
            return "🟩" * f + "⬜" * (10 - f)
        cached = get_cached_configs()
        cache_age = int(time.monotonic() - _CACHE_TIME) if cached else -1
        cache_info = f"{len(cached)} configs ({cache_age}s ago)" if cached else "empty"
        settings = get_settings()
        await update.message.reply_text(
            "⚙️ <b>وضعیت سرور</b>\n"
            "━━━━━━━━━━━━━━━━━━━\n"
            f"🧠 CPU: {cpu}% [{bar(cpu)}]\n"
            f"📟 RAM: {ram.percent}% [{bar(ram.percent)}]\n"
            f"💾 کش: {cache_info}\n"
            f"📢 فاصله کانال: {settings['channel_interval']//60} دقیقه\n"
            f"📡 فاصله گروه: {settings['group_interval']//3600} ساعت\n"
            f"🌐 Domain: {BASE_URL}\n"
            "━━━━━━━━━━━━━━━━━━━\n🟢 پایدار",
            parse_mode='HTML'
        )
    except Exception as e:
        await update.message.reply_text(f"❌ خطا: {e}")

async def ask_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not AI_API_KEY:
        await update.message.reply_text("❌ کلید هوش مصنوعی (AI_API_KEY) در سرور تنظیم نشده است."); return
    if not context.args:
        await update.message.reply_text("🤖 فرمت: /ask [سوال]"); return
    query_text = " ".join(context.args)
    p_msg = await update.message.reply_text("🤖 در حال پردازش...")
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                "https://openrouter.ai/api/v1/chat/completions",
                headers={
                    "Authorization": f"Bearer {AI_API_KEY}",
                    "Content-Type": "application/json",
                    "HTTP-Referer": f"https://{BASE_URL}",
                    "X-Title": "Config Collector Bot"
                },
                json={
                    "model": "mistralai/mistral-7b-instruct:free",
                    "messages": [
                        {"role": "system", "content": "پاسخ‌ها را به فارسی و کوتاه بده."},
                        {"role": "user", "content": query_text}
                    ]
                },
                timeout=aiohttp.ClientTimeout(total=20)
            ) as resp:
                if resp.status == 200:
                    r_json = await resp.json()
                    answer = r_json["choices"][0]["message"]["content"]
                    await update.message.reply_text(f"🤖 <b>پاسخ:</b>\n\n{answer}", parse_mode='HTML')
                else:
                    await update.message.reply_text(f"❌ خطا از سرور AI: {resp.status}")
    except Exception as e:
        await update.message.reply_text(f"❌ خطا: {str(e)}")
    finally:
        try: await p_msg.delete()
        except: pass

async def stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    s = stats_db.get_user(uid)
    allowed, status = check_user_limit(uid)
    refs = load_referrals()
    ref_count = len(refs["referrals"].get(str(uid), []))
    bonus = refs["bonus"].get(str(uid), 0)
    remaining = "♾ نامحدود" if status == "VIP" else f"{status} فایل"
    vip_badge = "💎 VIP" if status == "VIP" else "👤 عادی"
    await update.message.reply_text(
        "📊 <b>آمار شخصی</b>\n"
        "━━━━━━━━━━━━━━━━━━━\n"
        f"🏷 حساب: {vip_badge}\n"
        f"✅ باقیمانده: {remaining}\n"
        f"🎁 دعوت‌ها: {ref_count} نفر | بونوس: +{bonus}/روز\n"
        f"📦 کل کانفیگ: {s['configs']}\n"
        f"📤 کل درخواست: {s['requests']}\n"
        "━━━━━━━━━━━━━━━━━━━",
        parse_mode='HTML'
    )

async def mysub_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    link = f"https://{BASE_URL}/sub/{uid}"
    await update.message.reply_text(
        f"🔗 <b>لینک سابسکریپشن شخصی:</b>\n<code>{link}</code>\n\n"
        "✅ همیشه آپدیت است (کش ۴۰ دقیقه‌ای)\n"
        "📱 در v2rayNG: ➕ > اشتراک > لینک\n"
        "📱 در Nekobox: Profile > New > URL",
        parse_mode='HTML'
    )
# ═══════════════════════════════════════
# PART 9 — get_all + handle_text (Dynamic sources & Link parsing)
# ═══════════════════════════════════════
async def get_all_configs(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private":
        return
    msg = update.callback_query.message if update.callback_query else update.message
    uid = update.effective_user.id
    allowed, status = check_user_limit(uid)
    if not allowed:
        await msg.reply_text(status); return
    remaining_text = "VIP ♾" if status == "VIP" else f"{status} فایل باقیمانده"
    cached = get_cached_configs()
    cache_note = f"\n💾 کش فعال: {len(cached)} کانفیگ آماده" if cached else ""
    await msg.reply_text(
        f"🔢 تعداد منابع را وارد کنید (۱ تا {len(load_sources())}):\n"
        f"وضعیت اشتراک: {remaining_text}{cache_note}"
    )
    context.user_data['waiting_for_source_count'] = True

async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private":
        return
    uid = update.effective_user.id
    username = update.effective_user.username or update.effective_user.first_name or str(uid)

    admin_waiting = context.user_data.get('admin_waiting')
    if uid == ADMIN_ID and admin_waiting:
        target_input = update.message.text.strip()
        limits = LightDB.load(USER_LIMITS_FILE, {"vip_users": [], "usage": {}, "last_reset": ""})
        
        if admin_waiting == 'add_vip':
            if target_input not in limits["vip_users"]:
                limits["vip_users"].append(target_input)
                LightDB.save(USER_LIMITS_FILE, limits)
            await update.message.reply_text(f"✅ کاربر <code>{target_input}</code> VIP شد.", parse_mode='HTML')
            
        elif admin_waiting == 'remove_vip':
            if target_input in limits["vip_users"]:
                limits["vip_users"].remove(target_input)
                LightDB.save(USER_LIMITS_FILE, limits)
            await update.message.reply_text(f"✅ کاربر <code>{target_input}</code> از VIP حذف شد.", parse_mode='HTML')
            
        elif admin_waiting == 'set_channel_interval':
            try:
                minutes = int(target_input)
                if minutes < 10: raise ValueError
                settings = get_settings()
                settings['channel_interval'] = minutes * 60
                LightDB.save(SETTINGS_FILE, settings)
                await update.message.reply_text(f"✅ فاصله کانال: {minutes} دقیقه\n⚠️ ریستارت نیاز است.")
            except:
                await update.message.reply_text("❌ عدد نامعتبر (حداقل ۱۰ دقیقه)")
                
        elif admin_waiting == 'set_group_interval':
            try:
                hours = int(target_input)
                if hours < 1: raise ValueError
                settings = get_settings()
                settings['group_interval'] = hours * 3600
                LightDB.save(SETTINGS_FILE, settings)
                await update.message.reply_text(f"✅ فاصله گروه: {hours} ساعت\n⚠️ ریستارت نیاز است.")
            except:
                await update.message.reply_text("❌ عدد نامعتبر (حداقل ۱ ساعت)")

        elif admin_waiting == 'add_source':
            url = target_input
            if not url.startswith("http"):
                await update.message.reply_text("❌ لینک نامعتبر. باید با http شروع شود.")
                return
            p_msg = await update.message.reply_text("⏳ در حال بررسی منبع...")
            async with aiohttp.ClientSession() as session:
                try:
                    async with session.get(url, timeout=10) as resp:
                        if resp.status != 200:
                            await p_msg.edit_text(f"❌ خطا: HTTP {resp.status}")
                            return
                        text = await resp.text()
                        links = extract_all_links(text)
                        if not links:
                            await p_msg.edit_text("❌ این لینک هیچ کانفیگ V2Ray ندارد.")
                            return
                except Exception as e:
                    await p_msg.edit_text(f"❌ خطا در اتصال: {e}")
                    return
            if add_extra_source(url):
                set_cached_configs([]) 
                await p_msg.edit_text(f"✅ منبع اضافه شد!\n📊 یافت شد: {len(links)} کانفیگ\n🔄 کش پاک شد.")
            else:
                await p_msg.edit_text("⚠️ این منبع قبلاً در لیست بود.")
                
        elif admin_waiting == 'remove_source':
            if remove_extra_source(target_input):
                await update.message.reply_text("✅ منبع با موفقیت حذف شد.")
            else:
                await update.message.reply_text("❌ این منبع در لیست منابع داینامیک پیدا نشد.")

        context.user_data['admin_waiting'] = None
        return

    if context.user_data.get('waiting_for_source_count'):
        try:
            num = int(update.message.text.strip())
            sources_len = len(load_sources())
            if num < 1 or num > sources_len:
                raise ValueError
        except ValueError:
            await update.message.reply_text(f"❌ عدد نامعتبر. بین ۱ تا {len(load_sources())} وارد کنید.")
            return
        context.user_data['waiting_for_source_count'] = False
        context.user_data['selected_sources_count'] = num
        proto = context.user_data.get('protocol_filter', 'all')
        proto_text = f"فیلتر: {proto}" if proto != 'all' else "همه پروتکل‌ها"
        fmt_keyboard = [[
            InlineKeyboardButton("📄 فایل TXT",  callback_data="fmt_txt"),
            InlineKeyboardButton("📋 فایل JSON", callback_data="fmt_json")
        ]]
        await update.message.reply_text(
            f"✅ {num} منبع | {proto_text}\nفرمت خروجی را انتخاب کنید:",
            reply_markup=InlineKeyboardMarkup(fmt_keyboard)
        )
        return

    if context.user_data.get('waiting_for_config_count'):
        all_cfgs = context.user_data.get('all_configs', [])
        try:
            num_configs = int(update.message.text.strip())
            if num_configs < 1 or num_configs > len(all_cfgs):
                raise ValueError
        except ValueError:
            await update.message.reply_text(f"❌ عدد نامعتبر. بین ۱ تا {len(all_cfgs)} وارد کنید.")
            return
        context.user_data['waiting_for_config_count'] = False
        progress_msg = await update.message.reply_text("⏳ در حال تولید فایل...")
        allowed, status = check_user_limit(uid)
        if not allowed:
            await update.message.reply_text(status)
            await progress_msg.delete()
            return
        selected = all_cfgs[:num_configs]
        fmt = context.user_data.get('output_format', 'txt')
        filename = f"configs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.{fmt}"
        output_data = "\n".join(selected) if fmt == 'txt' else build_custom_json(selected)
        with open(filename, 'w', encoding='utf-8') as f:
            f.write(output_data)
        increment_user_usage(uid)
        stats_db.update_user(uid, username, update.effective_user.first_name or "", num_configs, 1, 0)
        logger.info(f"User {uid} downloaded {num_configs} configs")
        caption = (
            "✨ <b>پردازش کامل شد</b>\n"
            "━━━━━━━━━━━━━━━━━━━\n"
            f"📦 {num_configs} کانفیگ از {len(all_cfgs)}\n"
            f"━━━━━━━━━━━━━━━━━━━\n🚀 {BOT_USERNAME}"
        )
        with open(filename, 'rb') as f:
            await update.message.reply_document(document=f, filename=filename, caption=caption, parse_mode='HTML')
        try: os.remove(filename)
        except: pass
        await progress_msg.delete()
        return

    # پردازش متون ارسالی توسط کاربر (ذخیره در user_data بدون مصرف لیمیت اولیه)
    links = extract_all_links(update.message.text)
    if links:
        context.user_data['all_configs'] = links
        context.user_data['waiting_for_config_count'] = True
        context.user_data['output_format'] = 'txt'
        await update.message.reply_text(
            f"✅ <code>{len(links)}</code> کانفیگ استخراج شد.\n"
            f"🔢 چه تعداد در فایل قرار بگیرد؟ (۱ تا {len(links)}):",
            parse_mode='HTML'
        )
    else:
        await update.message.reply_text("💬 دستور ناشناخته. /help برای راهنما")
# ═══════════════════════════════════════
# PART 10 — ping
# ═══════════════════════════════════════
async def ping_config_simple(configs: list) -> list:
    results = []
    async with aiohttp.ClientSession() as session:
        for cfg in configs[:10]:
            try:
                parsed = urlparse(cfg)
                hostname = parsed.hostname
                if not hostname:
                    continue
                start_t = time.monotonic()
                try:
                    async with session.head(
                        f"https://{hostname}",
                        timeout=aiohttp.ClientTimeout(total=3),
                        allow_redirects=True,
                        ssl=False
                    ) as resp:
                        elapsed = int((time.monotonic() - start_t) * 1000)
                        results.append((hostname, elapsed, "✅"))
                except:
                    results.append((hostname, -1, "❌"))
            except:
                continue
    return results

async def ping_random_10(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    p_msg = await query.message.reply_text("🏓 در حال پینگ ۱۰ کانفیگ...")

    live_cfgs = get_cached_configs()
    if not live_cfgs:
        await query.message.edit_text("⏳ کش خالی است. در حال دریافت...")
        live_cfgs = await refresh_cache_if_needed()

    if not live_cfgs:
        await query.message.reply_text("❌ کانفیگی یافت نشد.")
        await p_msg.delete()
        return

    sample = random.sample(live_cfgs, min(10, len(live_cfgs)))
    results = await ping_config_simple(sample)
    if not results:
        await query.message.reply_text("❌ نتیجه‌ای یافت نشد.")
        await p_msg.delete()
        return

    msg = "🏓 <b>نتایج پینگ:</b>\n━━━━━━━━━━━━━━━━━━━\n"
    for i, (host, ms, icon) in enumerate(results, 1):
        ms_text = f"{ms}ms" if ms >= 0 else "timeout"
        msg += f"{i}. {icon} <code>{host[:35]}</code> — {ms_text}\n"
    msg += "\n⚠️ این پینگ HTTP است و نشان‌دهنده سرعت واقعی VPN نیست."
    await query.message.reply_text(msg, parse_mode='HTML')
    await p_msg.delete()
# ═══════════════════════════════════════
# PART 11 — پنل ادمین
# ═══════════════════════════════════════
async def admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    settings = get_settings()
    keyboard = [
        [
            InlineKeyboardButton("📊 آمار کامل",       callback_data="admin_stats"),
            InlineKeyboardButton("👥 لیست VIP",         callback_data="admin_viplist"),
        ],
        [
            InlineKeyboardButton("📢 ارسال به کانال",   callback_data="admin_postchannel"),
            InlineKeyboardButton("💾 بکاپ دیتابیس",    callback_data="admin_backup"),
        ],
        [
            InlineKeyboardButton("✅ افزودن VIP",       callback_data="admin_addvip"),
            InlineKeyboardButton("❌ حذف VIP",          callback_data="admin_removevip"),
        ],
        [
            InlineKeyboardButton("➕ افزودن منبع",      callback_data="admin_add_source"),
            InlineKeyboardButton("🗑️ حذف منبع",         callback_data="admin_remove_source"),
        ],
        [
            InlineKeyboardButton("🔄 تازه‌سازی کش",    callback_data="admin_clearcache"),
            InlineKeyboardButton("⚙️ وضعیت سرور",      callback_data="admin_health"),
        ],
        [
            InlineKeyboardButton("📡 گروه‌های من",      callback_data="admin_grouplist"),
            InlineKeyboardButton("📋 لاگ‌ها",           callback_data="admin_logs"),
        ],
        [
            InlineKeyboardButton("⏱ فاصله کانال", callback_data="admin_set_ch_interval"),
            InlineKeyboardButton("⏱ فاصله گروه",  callback_data="admin_set_gr_interval"),
        ],
        [InlineKeyboardButton("🌐 داشبورد وب", url=f"https://{BASE_URL}/dashboard")],
    ]
    await update.message.reply_text(
        f"🔐 <b>پنل ادمین</b>\n"
        "━━━━━━━━━━━━━━━━━━━\n"
        f"👤 Hesam | @Ultimatetech99\n"
        f"⏱ کانال: {settings['channel_interval']//60} دقیقه | گروه: {settings['group_interval']//3600} ساعت",
        parse_mode='HTML',
        reply_markup=InlineKeyboardMarkup(keyboard)
    )

async def handle_admin_callbacks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query.from_user.id != ADMIN_ID:
        await query.answer("⛔ فقط ادمین", show_alert=True); return
    data = query.data

    if data == "admin_stats":
        g = stats_db.get_global()
        all_users = stats_db.get_all_users()
        user_list = ""
        for i, (uid, udata) in enumerate(list(all_users.items())[:15], 1):
            uname = f"@{udata.get('username','')}" if udata.get('username') else udata.get('first_name','ناشناس')
            user_list += f"{i}. {uname} (<code>{uid}</code>) — {udata.get('requests',0)} درخواست\n"
        history = stats_db.data.get("daily_history", {})
        last7 = sorted(history.items())[-7:]
        hist_text = "\n".join([f"  {d}: {c}" for d, c in last7]) or "  ندارد"
        cached = get_cached_configs()
        await query.message.reply_text(
            "📊 <b>آمار کامل</b>\n"
            "━━━━━━━━━━━━━━━━━━━\n"
            f"👥 کاربران: {g['total_users']}\n"
            f"📤 درخواست‌ها: {g['total_requests']}\n"
            f"📦 کانفیگ‌ها: {g['total_configs']}\n"
            f"❌ خطاها: {g['total_errors']}\n"
            f"💾 کش فعلی: {len(cached)} configs\n\n"
            f"📅 <b>۷ روز اخیر:</b>\n{hist_text}\n\n"
            f"👤 <b>کاربران:</b>\n{user_list}",
            parse_mode='HTML'
        )
    elif data == "admin_viplist":
        limits = LightDB.load(USER_LIMITS_FILE, {"vip_users": []})
        vips = limits.get("vip_users", [])
        msg = "🏆 <b>VIPها:</b>\n" + ("\n".join([f"• <code>{v}</code>" for v in vips]) or "ندارد")
        await query.message.reply_text(msg, parse_mode='HTML')
    elif data == "admin_postchannel":
        await query.message.reply_text("📢 در حال ارسال...")
        ok = await send_configs_to_channel(context.application)
        await query.message.reply_text("✅ ارسال شد." if ok else "❌ خطا در ارسال")
    elif data == "admin_backup":
        for fname in [STATS_FILE, USER_LIMITS_FILE, GROUP_LIST_FILE, REFERRALS_FILE, SETTINGS_FILE, SOURCES_FILE]:
            if os.path.exists(fname):
                with open(fname, 'rb') as f:
                    await context.bot.send_document(chat_id=ADMIN_ID, document=f, filename=fname)
        await query.message.reply_text("✅ بکاپ ارسال شد.")
    elif data == "admin_addvip":
        context.user_data['admin_waiting'] = 'add_vip'
        await query.message.reply_text("✅ آیدی عددی کاربر را بفرستید:")
    elif data == "admin_removevip":
        context.user_data['admin_waiting'] = 'remove_vip'
        await query.message.reply_text("❌ آیدی عددی کاربر را بفرستید:")
    elif data == "admin_add_source":
        context.user_data['admin_waiting'] = 'add_source'
        await query.message.reply_text("🔗 لینک raw منبع جدید (GitHub) را بفرستید:")
    elif data == "admin_remove_source":
        context.user_data['admin_waiting'] = 'remove_source'
        await query.message.reply_text("🗑 لینک منبعی که می‌خواهید حذف کنید را بفرستید:")
    elif data == "admin_clearcache":
        set_cached_configs([])
        await query.message.reply_text("🔄 کش پاک شد. دفعه بعد زنده دریافت می‌شود.")
    elif data == "admin_health":
        try:
            import psutil
            cpu = psutil.cpu_percent(interval=0.5)
            ram = psutil.virtual_memory()
            cached = get_cached_configs()
            await query.message.reply_text(
                f"⚙️ CPU: {cpu}% | RAM: {ram.percent}%\n"
                f"💾 کش: {len(cached)} configs\n🟢 پایدار"
            )
        except:
            await query.message.reply_text("❌ psutil نصب نیست.")
    elif data == "admin_grouplist":
        groups = LightDB.load(GROUP_LIST_FILE, [])
        msg = "📡 <b>گروه‌ها:</b>\n" + ("\n".join([f"• <code>{g}</code>" for g in groups]) or "ندارد")
        await query.message.reply_text(msg, parse_mode='HTML')
    elif data == "admin_logs":
        if os.path.exists(LOG_FILE):
            with open(LOG_FILE, 'rb') as f:
                await context.bot.send_document(chat_id=ADMIN_ID, document=f, filename="bot.log")
        else:
            await query.message.reply_text("❌ فایل لاگ وجود ندارد.")
    elif data == "admin_set_ch_interval":
        context.user_data['admin_waiting'] = 'set_channel_interval'
        await query.message.reply_text("⏱ فاصله ارسال به کانال (حداقل ۱۰):")
    elif data == "admin_set_gr_interval":
        context.user_data['admin_waiting'] = 'set_group_interval'
        await query.message.reply_text("⏱ فاصله ارسال به گروه (حداقل ۱):")
# ═══════════════════════════════════════
# PART 12 — button_callback + فیلتر + لایو
# ═══════════════════════════════════════
async def button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data
    uid = query.from_user.id

    if data.startswith("admin_"):
        await handle_admin_callbacks(update, context)
        return

    if data == "get_all":
        await get_all_configs(update, context)
        
    elif data == "get_all_live":
        progress_msg = await query.message.reply_text("⏳ در حال دریافت از تمامی منابع (ممکن است زمان‌بر باشد)...")
        sources = load_sources()
        async with aiohttp.ClientSession() as session:
            all_cfgs, s, f = await collect_all_configs(
                session, sources,
                lambda x: progress_msg.edit_text(x),
                protocol_filter='all'
            )
        if all_cfgs:
            context.user_data['all_configs'] = all_cfgs
            context.user_data['waiting_for_config_count'] = True
            context.user_data['output_format'] = 'txt'
            await progress_msg.edit_text(
                f"✅ دریافت زنده تکمیل شد.\n"
                f"📦 استخراج: {len(all_cfgs)} کانفیگ\n\n"
                f"🔢 چه تعداد را در فایل می‌خواهید؟ (۱ تا {len(all_cfgs)}):"
            )
        else:
            await progress_msg.edit_text("❌ هیچ کانفیگی در منابع زنده یافت نشد.")

    elif data == "help_menu":
        await help_command(update, context)
    elif data == "ask_ai":
        await query.message.reply_text("🤖 سوال خود را با دستور /ask [سوال] بپرسید.")

    elif data == "filter_proto":
        keyboard = [
            [
                InlineKeyboardButton("🌐 همه پروتکل‌ها", callback_data="proto_all"),
                InlineKeyboardButton("🔵 VLESS",          callback_data="proto_vless"),
            ],
            [
                InlineKeyboardButton("🟣 VMESS",          callback_data="proto_vmess"),
                InlineKeyboardButton("🔴 Trojan",         callback_data="proto_trojan"),
            ],
            [
                InlineKeyboardButton("🟡 Shadowsocks",    callback_data="proto_ss"),
                InlineKeyboardButton("🟠 Hysteria2",      callback_data="proto_hysteria2"),
            ],
        ]
        await query.message.reply_text(
            "🔍 <b>فیلتر پروتکل</b>\n\nپروتکل مورد نظر را انتخاب کنید:",
            parse_mode='HTML',
            reply_markup=InlineKeyboardMarkup(keyboard)
        )

    elif data.startswith("proto_"):
        proto = data.split("_", 1)[1]
        context.user_data['protocol_filter'] = proto
        proto_name = {
            "all": "همه", "vless": "VLESS", "vmess": "VMESS",
            "trojan": "Trojan", "ss": "Shadowsocks", "hysteria2": "Hysteria2"
        }.get(proto, proto)
        await query.message.reply_text(
            f"✅ فیلتر فعال شد: <b>{proto_name}</b>\nحالا دریافت را بزنید.",
            parse_mode='HTML'
        )

    elif data == "invite":
        bot_info = await context.bot.get_me()
        link = f"https://t.me/{bot_info.username}?start=ref_{uid}"
        refs = load_referrals()
        count = len(refs["referrals"].get(str(uid), []))
        bonus = refs["bonus"].get(str(uid), 0)
        await query.message.reply_text(
            f"🎁 <b>لینک دعوت:</b>\n<code>{link}</code>\n\n👥 دعوت‌ها: {count}\n💡 بونوس: +{bonus}",
            parse_mode='HTML'
        )

    elif data == "my_sub":
        link = f"https://{BASE_URL}/sub/{uid}"
        await query.message.reply_text(
            f"🔗 <b>لینک سابسکریپشن:</b>\n<code>{link}</code>\n\n"
            "✅ کش ۴۰ دقیقه‌ای\n📱 در v2rayNG یا Nekobox وارد کنید.",
            parse_mode='HTML'
        )

    elif data == "ping_test":
        keyboard = [[
            InlineKeyboardButton("✅ می‌دانم پینگ ساده است", callback_data="ping_confirm"),
            InlineKeyboardButton("❌ انصراف",                callback_data="ping_cancel"),
        ]]
        await query.message.reply_text(
            "⚠️ این پینگ ساده HTTP است.\nادامه می‌دهید؟",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
    elif data == "ping_confirm":
        await ping_random_10(update, context)
    elif data == "ping_cancel":
        await query.message.reply_text("❌ لغو شد.")

    elif data == "stats_self":
        s = stats_db.get_user(uid)
        allowed, status = check_user_limit(uid)
        refs = load_referrals()
        bonus = refs["bonus"].get(str(uid), 0)
        remaining = "♾ نامحدود" if status == "VIP" else f"{status} فایل"
        await query.message.reply_text(
            "📊 <b>آمار شما:</b>\n"
            f"📥 درخواست‌ها: {s['requests']}\n"
            f"📦 کانفیگ‌ها: {s['configs']}\n"
            f"🎯 امروز: {remaining}\n"
            f"🎁 بونوس دعوت: +{bonus}",
            parse_mode='HTML'
        )
    elif data == "stats_top":
        g = stats_db.get_global()
        await query.message.reply_text(
            "📊 <b>آمار کل:</b>\n"
            f"👥 کاربران: {g['total_users']}\n"
            f"📦 کانفیگ‌ها: {g['total_configs']}\n"
            f"📨 درخواست‌ها: {g['total_requests']}",
            parse_mode='HTML'
        )

    elif data.startswith("fmt_"):
        fmt = data.split("_")[1]
        context.user_data['output_format'] = fmt
        num = context.user_data.get('selected_sources_count', 5)
        proto = context.user_data.get('protocol_filter', 'all')
        progress_msg = await query.message.reply_text(
            f"⏳ در حال دریافت از {num} منبع (فیلتر: {proto})...\nصبر کنید ⏳"
        )
        try:
            cached = get_cached_configs()
            if cached and num <= 5 and proto == 'all':
                all_cfgs = cached
                await progress_msg.edit_text(f"⚡ از کش بارگذاری شد: {len(all_cfgs)} کانفیگ")
            else:
                async with aiohttp.ClientSession() as session:
                    all_cfgs, s_count, f_count = await asyncio.wait_for(
                        collect_all_configs(
                            session, load_sources()[:num],
                            lambda x: progress_msg.edit_text(x),
                            protocol_filter=proto
                        ),
                        timeout=90.0
                    )
                # حل باگ کش فیلتر شده: تنها در صورتی که پروتکل "all" است کش سراسری را آپدیت کن
                if all_cfgs and proto == 'all':
                    set_cached_configs(all_cfgs)
        except asyncio.TimeoutError:
            await query.message.reply_text("⏱️ زمان پردازش طولانی شد.")
            await progress_msg.delete()
            return

        if not all_cfgs:
            await query.message.reply_text("⚠️ هیچ کانفیگی یافت نشد.")
            await progress_msg.delete()
            return

        context.user_data['all_configs'] = all_cfgs
        context.user_data['waiting_for_config_count'] = True
        await query.message.reply_text(
            f"✅ {len(all_cfgs)} کانفیگ دریافت شد!\n"
            f"🔢 تعداد دلخواه را وارد کنید (۱ تا {len(all_cfgs)}):"
        )
        await progress_msg.delete()

    elif data == "lucky":
        p_msg = await query.message.reply_text("🎲 انتخاب کانفیگ تصادفی...")
        cfgs = get_cached_configs()
        if not cfgs:
            async with aiohttp.ClientSession() as session:
                cfgs = await process_source(session, random.choice(load_sources()[:10]))
        if cfgs:
            await query.message.reply_text(
                f"🎲 <b>کانفیگ تصادفی:</b>\n\n<code>{random.choice(cfgs)}</code>",
                parse_mode='HTML'
            )
        else:
            await query.message.reply_text("❌ منبع خالی بود.")
        await p_msg.delete()
# ═══════════════════════════════════════
# PART 13 — channel + groups 
# ═══════════════════════════════════════
async def send_configs_to_channel(application) -> bool:
    try:
        all_cfgs = get_cached_configs()
        if not all_cfgs:
            async with aiohttp.ClientSession() as session:
                all_cfgs, _, _ = await collect_all_configs(session, load_sources()[:5])
            if all_cfgs:
                set_cached_configs(all_cfgs)

        if not all_cfgs:
            logger.warning("Channel post: no configs found")
            return False

        selected = random.sample(all_cfgs, min(10, len(all_cfgs)))
        configs_text = "\n\n".join([f"<code>{cfg}</code>" for cfg in selected])
        tz = pytz.timezone('Asia/Tehran')
        time_str = datetime.now(tz).strftime("%H:%M")
        channel_msg = (
            "🚀 <b>گلچین ۱۰ کانفیگ</b>\n"
            "━━━━━━━━━━━━━━━━━━━\n\n"
            f"{configs_text}\n\n"
            f"⏱ {time_str} | 🤖 {BOT_USERNAME}"
        )
        inline_btn = [[InlineKeyboardButton(
            "📥 دریافت بیشتر",
            url=f"https://t.me/{BOT_USERNAME.lstrip('@')}"
        )]]
        await application.bot.send_message(
            chat_id=CHANNEL_ID, text=channel_msg,
            parse_mode='HTML', reply_markup=InlineKeyboardMarkup(inline_btn)
        )
        logger.info("Channel post sent successfully")
        return True
    except Exception as e:
        logger.error(f"Channel post error: {e}")
        return False

async def send_configs_to_groups(context: ContextTypes.DEFAULT_TYPE):
    groups = LightDB.load(GROUP_LIST_FILE, [])
    if not groups: return

    all_cfgs = get_cached_configs()
    if not all_cfgs:
        async with aiohttp.ClientSession() as session:
            all_cfgs, _, _ = await collect_all_configs(session, load_sources()[:3])
        if all_cfgs:
            set_cached_configs(all_cfgs)

    if not all_cfgs: return

    to_remove = []
    for chat_id in groups:
        try:
            selected = random.sample(all_cfgs, min(10, len(all_cfgs)))
            configs_text = "\n\n".join([f"<code>{cfg}</code>" for cfg in selected])
            tz = pytz.timezone('Asia/Tehran')
            time_str = datetime.now(tz).strftime("%H:%M")
            await context.bot.send_message(
                chat_id=chat_id,
                text=(
                    "🚀 <b>کانفیگ‌های تازه</b>\n"
                    "━━━━━━━━━━━━━━━━━━━\n"
                    f"{configs_text}\n\n"
                    f"⏱ {time_str} | 🤖 {BOT_USERNAME}"
                ),
                parse_mode='HTML'
            )
        except Exception as e:
            logger.error(f"Group post error for {chat_id}: {e}")
            if "kicked" in str(e).lower() or "forbidden" in str(e).lower() or "not found" in str(e).lower():
                to_remove.append(chat_id)
    if to_remove:
        for cid in to_remove:
            groups.remove(cid)
        LightDB.save(GROUP_LIST_FILE, groups)
# ═══════════════════════════════════════
# PART 14 — group commands + Flask
# ═══════════════════════════════════════
async def addgroup_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    if update.effective_chat.type == "private":
        await update.message.reply_text("⚠️ این دستور باید در گروه مورد نظر فرستاده شود.")
        return
    chat_id = update.effective_chat.id
    chat_title = update.effective_chat.title or str(chat_id)
    groups = LightDB.load(GROUP_LIST_FILE, [])
    if chat_id not in groups:
        groups.append(chat_id)
        LightDB.save(GROUP_LIST_FILE, groups)
        await update.message.reply_text(f"✅ گروه <b>{chat_title}</b> اضافه شد.", parse_mode='HTML')
    else:
        await update.message.reply_text("این گروه قبلاً ثبت شده.")

async def removegroup_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    chat_id = update.effective_chat.id
    groups = LightDB.load(GROUP_LIST_FILE, [])
    if chat_id in groups:
        groups.remove(chat_id)
        LightDB.save(GROUP_LIST_FILE, groups)
        await update.message.reply_text("✅ گروه از لیست حذف شد.")
    else:
        await update.message.reply_text("این گروه در لیست نبود.")

async def grouplist_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    groups = LightDB.load(GROUP_LIST_FILE, [])
    msg = "📡 <b>گروه‌ها:</b>\n" + ("\n".join([f"• <code>{g}</code>" for g in groups]) or "ندارد")
    await update.message.reply_text(msg, parse_mode='HTML')

async def getcache_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return
    cfgs = get_cached_configs()
    if not cfgs:
        await update.message.reply_text("⏳ کش خالی است.")
        return
    selected = random.sample(cfgs, min(5, len(cfgs)))
    text = "⚡ <b>کانفیگ‌های سریع (کش):</b>\n\n" + "\n\n".join([f"<code>{c}</code>" for c in selected])
    await update.message.reply_text(text, parse_mode='HTML')

async def getlive_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return
    p = await update.message.reply_text("⏳ دریافت لحظه‌ای (کمی زمانبر)...")
    async with aiohttp.ClientSession() as session:
        all_cfgs, _, _ = await collect_all_configs(session, load_sources()[:5])
    if all_cfgs:
        selected = random.sample(all_cfgs, min(5, len(all_cfgs)))
        text = "🌐 <b>کانفیگ‌های زنده:</b>\n\n" + "\n\n".join([f"<code>{c}</code>" for c in selected])
        await p.edit_text(text, parse_mode='HTML')
    else:
        await p.edit_text("❌ کانفیگی یافت نشد.")

async def post_to_channel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    p_msg = await update.message.reply_text("📢 در حال ارسال...")
    ok = await send_configs_to_channel(context.application)
    await update.message.reply_text("✅ ارسال شد." if ok else "❌ خطا")
    await p_msg.delete()

async def backup_database_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != ADMIN_ID: return
    for fname in [STATS_FILE, USER_LIMITS_FILE, GROUP_LIST_FILE, REFERRALS_FILE, SETTINGS_FILE, SOURCES_FILE]:
        if os.path.exists(fname):
            with open(fname, 'rb') as f:
                await context.bot.send_document(chat_id=ADMIN_ID, document=f, filename=fname)
    await update.message.reply_text("✅ بکاپ کامل ارسال شد.")

# ─── Flask ───
flask_app = Flask(__name__)

@flask_app.route('/')
def home():
    cached = get_cached_configs()
    return json.dumps({
        "status": "ok",
        "bot": BOT_USERNAME,
        "cache_size": len(cached)
    }), 200, {'Content-Type': 'application/json'}

@flask_app.route('/health')
def health_check():
    cached = get_cached_configs()
    return json.dumps({
        "status": "healthy",
        "cache_configs": len(cached),
        "cache_age_seconds": int(time.monotonic() - _CACHE_TIME) if cached else -1
    }), 200, {'Content-Type': 'application/json'}

@flask_app.route('/dashboard')
def dashboard():
    g = stats_db.get_global()
    cached = get_cached_configs()
    history = stats_db.data.get("daily_history", {})
    last7 = sorted(history.items())[-7:]
    chart_labels = json.dumps([d for d, _ in last7])
    chart_data   = json.dumps([c for _, c in last7])
    html = f"""<!DOCTYPE html>
<html><head><title>Config Collector</title><meta charset="utf-8">
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
body{{background:#0d1117;color:#c9d1d9;font-family:sans-serif;margin:0;padding:20px}}
.container{{max-width:960px;margin:auto}}
h1{{color:#58a6ff;text-align:center;margin-bottom:24px}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:16px;margin:20px 0}}
.card{{background:#161b22;border:1px solid #30363d;padding:20px;border-radius:10px;text-align:center}}
.metric{{font-size:2em;font-weight:bold;color:#3fb950;margin:8px 0}}
.label{{color:#8b949e;font-size:.9em}}
.chart-box{{background:#161b22;border:1px solid #30363d;padding:20px;border-radius:10px;margin-top:20px}}
.status{{text-align:center;margin-top:20px;color:#3fb950;padding:10px;
         background:#161b22;border-radius:8px;border:1px solid #30363d}}
</style></head>
<body><div class="container">
<h1>📊 Config Collector Dashboard</h1>
<div class="grid">
<div class="card"><div class="label">کاربران</div><div class="metric">{g['total_users']}</div></div>
<div class="card"><div class="label">درخواست‌ها</div><div class="metric">{g['total_requests']}</div></div>
<div class="card"><div class="label">کانفیگ‌ها</div><div class="metric">{g['total_configs']}</div></div>
<div class="card"><div class="label">کش فعلی</div><div class="metric">{len(cached)}</div></div>
</div>
<div class="chart-box">
<h3 style="color:#58a6ff;margin:0 0 16px">📈 فعالیت ۷ روز اخیر</h3>
<canvas id="chart" height="100"></canvas>
</div>
<div class="status">🟢 Bot Running | {BOT_USERNAME} | Railway</div>
</div>
<script>
new Chart(document.getElementById('chart'),{{
  type:'line',
  data:{{
    labels:{chart_labels},
    datasets:[{{
      label:'درخواست‌ها',
      data:{chart_data},
      borderColor:'#3fb950',
      backgroundColor:'rgba(63,185,80,0.1)',
      tension:0.4,fill:true
    }}]
  }},
  options:{{
    plugins:{{legend:{{labels:{{color:'#c9d1d9'}}}}}},
    scales:{{
      x:{{ticks:{{color:'#8b949e'}},grid:{{color:'#21262d'}}}},
      y:{{ticks:{{color:'#8b949e'}},grid:{{color:'#21262d'}}}}
    }}
  }}
}});
</script>
</body></html>"""
    return html

@flask_app.route('/sub/<int:user_id>')
def subscription(user_id):
    cached = get_cached_configs()
    if cached:
        return Response("\n".join(cached), content_type='text/plain; charset=utf-8')
    import requests as req_sync
    fetched = []
    for url in load_sources()[:5]:
        try:
            r = req_sync.get(url, timeout=8)
            if r.status_code == 200:
                fetched.extend(extract_all_links(r.text))
        except:
            continue
    configs = list(dict.fromkeys(fetched))
    if configs:
        set_cached_configs(configs)
    if not configs:
        return Response("# No configs available", content_type='text/plain; charset=utf-8')
    return Response("\n".join(configs), content_type='text/plain; charset=utf-8')

def run_flask():
    port = int(os.environ.get("PORT", 8080))
    flask_app.run(host='0.0.0.0', port=port, debug=False, use_reloader=False)
# ═══════════════════════════════════════
# PART 15 — jobs + main
# ═══════════════════════════════════════
async def auto_post_job(context: ContextTypes.DEFAULT_TYPE):
    await send_configs_to_channel(context.application)

async def group_post_job(context: ContextTypes.DEFAULT_TYPE):
    await send_configs_to_groups(context)

async def cache_refresh_job(context: ContextTypes.DEFAULT_TYPE):
    logger.info("Scheduled cache refresh started...")
    async with aiohttp.ClientSession() as session:
        configs, s, f = await collect_all_configs(session, load_sources()[:8])
    if configs:
        set_cached_configs(configs)
        logger.info(f"Cache refreshed: {len(configs)} configs (✅{s} ❌{f})")
    else:
        logger.warning("Cache refresh failed: no configs found")

def main():
    if not TOKEN:
        raise ValueError("❌ متغیر BOT_TOKEN تنظیم نشده!")

    threading.Thread(target=run_flask, daemon=True).start()
    logger.info(f"🌐 Flask started on port {os.environ.get('PORT', 8080)}")

    settings = get_settings()
    application = Application.builder().token(TOKEN).build()

    application.add_handler(CommandHandler("start",       start))
    application.add_handler(CommandHandler("help",        help_command))
    application.add_handler(CommandHandler("getall",      get_all_configs))
    application.add_handler(CommandHandler("health",      health_command))
    application.add_handler(CommandHandler("ask",         ask_command))
    application.add_handler(CommandHandler("stats",       stats_command))
    application.add_handler(CommandHandler("myid",        myid_command))
    application.add_handler(CommandHandler("invite",      invite_command))
    application.add_handler(CommandHandler("mysub",       mysub_command))
    application.add_handler(CommandHandler("sub",         mysub_command))
    application.add_handler(CommandHandler("makevip",     make_vip))
    application.add_handler(CommandHandler("unvip",       unvip))
    application.add_handler(CommandHandler("viplist",     viplist))
    application.add_handler(CommandHandler("admin",       admin_command))
    application.add_handler(CommandHandler("postchannel", post_to_channel_command))
    application.add_handler(CommandHandler("backup",      backup_database_command))
    application.add_handler(CommandHandler("addgroup",    addgroup_command))
    application.add_handler(CommandHandler("removegroup", removegroup_command))
    application.add_handler(CommandHandler("grouplist",   grouplist_command))
    application.add_handler(CommandHandler("getcache",    getcache_command))
    application.add_handler(CommandHandler("getlive",     getlive_command))
    application.add_handler(CommandHandler("logs",        logs_command))
    application.add_handler(CallbackQueryHandler(button_callback))
    application.add_handler(MessageHandler(
        filters.TEXT & ~filters.COMMAND & filters.ChatType.PRIVATE,
        handle_text
    ))

    application.job_queue.run_repeating(cache_refresh_job, interval=1800, first=10)
    application.job_queue.run_repeating(auto_post_job,     interval=settings['channel_interval'], first=60)
    application.job_queue.run_repeating(group_post_job,    interval=settings['group_interval'],   first=120)

    print("🚀 ربات استارت شد!")
    print(f"📡 کانال: {CHANNEL_ID}")
    print(f"🌐 Domain: {BASE_URL}")
    print(f"🔐 Admin: {ADMIN_ID}")
    print(f"⏱ کانال interval: {settings['channel_interval']//60} دقیقه")
    print(f"⏱ گروه interval: {settings['group_interval']//3600} ساعت")

    application.run_polling(drop_pending_updates=True)

if __name__ == "__main__":
    main()
