#!/usr/bin/env python3
"""
KOL Monitor - Main Server
KOL进度监控系统
"""

from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List
import sqlite3
import json
import os
import uuid
import asyncio
from datetime import datetime

app = FastAPI(title="KOL Monitor")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

BASE_DIR = os.path.dirname(__file__)
DB_PATH = os.path.join(BASE_DIR, "kol_monitor.db")
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
EMAIL_STATE_PATH = os.path.join(BASE_DIR, "email_state.json")

# ── Database (SQLite 本地 / PostgreSQL Supabase) ─────────
_is_pg = bool(os.environ.get("DATABASE_URL"))

def get_db():
    if _is_pg:
        import psycopg2
        from urllib.parse import urlparse
        url = urlparse(os.environ["DATABASE_URL"])
        conn = psycopg2.connect(
            host=url.hostname, port=url.port or 5432,
            user=url.username, password=url.password, database=url.path[1:]
        )
        return _PGWrapper(conn)
    else:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        return conn

class _SqlRow:
    """兼容 sqlite3.Row 风格的 PostgreSQL 行对象"""
    def __init__(self, d): self._d = d
    def __getitem__(self, k):
        if isinstance(k, int):
            return list(self._d.values())[k]
        return self._d[k]
    def __getattr__(self, k): return self._d.get(k)
    def __iter__(self): return iter(self._d)
    def keys(self): return list(self._d.keys())
    def values(self): return list(self._d.values())
    def items(self): return self._d.items()
    def dict(self): return self._d
    def __len__(self): return len(self._d)

class _PGCursor:
    def __init__(self, conn):
        self._conn = conn
        self._cur = conn.cursor()
        self.description = []
    def execute(self, sql, params=None):
        params = params or ()
        sql = sql.replace("INTEGER PRIMARY KEY AUTOINCREMENT", "SERIAL PRIMARY KEY")
        self._cur.execute(sql, params)
        self.description = self._cur.description or []
        return self
    def executemany(self, sql, params=None):
        for p in (params or []): self._cur.execute(sql, p)
        self.description = self._cur.description or []
        return self
    def fetchone(self):
        d = self._cur.fetchone()
        if d and self.description:
            return _SqlRow(dict(zip([x[0] for x in self.description], d)))
        return None
    def fetchall(self):
        rows = self._cur.fetchall()
        if not rows: return []
        return [_SqlRow(dict(zip([x[0] for x in self.description], r))) for r in rows]
    def fetchmany(self, n=None):
        rows = self._cur.fetchmany(n)
        if not rows: return []
        return [_SqlRow(dict(zip([x[0] for x in self.description], r))) for r in rows]
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def __iter__(self): return iter(self.fetchall() or [])

class _PGWrapper:
    def __init__(self, conn):
        self._conn = conn
    def cursor(self): return _PGCursor(self._conn)
    def execute(self, sql, params=None): return self.cursor().execute(sql, params)
    def executescript(self, sql): [self.execute(s) for s in sql.split(";") if s.strip()]
    def commit(self): self._conn.commit()
    def close(self): self._conn.close()
    def __enter__(self): return self
    def __exit__(self, *a): pass



def init_db():
    conn = get_db()
    c = conn.cursor()
    is_sqlite = not _is_pg

    tables = {
        "kols": """
            CREATE TABLE IF NOT EXISTS kols (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT, country TEXT,
                channel_name TEXT, channel_url TEXT, platform TEXT DEFAULT 'YouTube',
                tags TEXT, status TEXT NOT NULL DEFAULT '待发货', note TEXT,
                expected_online_date TEXT, video_url TEXT, views INTEGER DEFAULT 0,
                last_email_date TEXT, last_email_content TEXT, owner TEXT,
                product_brand TEXT, product_model TEXT, requester TEXT,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL
            )""",
        "emails": """
            CREATE TABLE IF NOT EXISTS emails (
                id IDENTITY_TYPE PRIMARY KEY, kol_id TEXT, msg_id TEXT,
                sender TEXT, subject TEXT, body TEXT, date TEXT,
                analyzed_status TEXT, created_at TEXT NOT NULL
            )""",
        "status_logs": """
            CREATE TABLE IF NOT EXISTS status_logs (
                id IDENTITY_TYPE PRIMARY KEY, kol_id TEXT NOT NULL,
                old_status TEXT, new_status TEXT, reason TEXT, created_at TEXT NOT NULL
            )""",
        "seo_keywords": """
            CREATE TABLE IF NOT EXISTS seo_keywords (
                id IDENTITY_TYPE PRIMARY KEY, keyword TEXT UNIQUE NOT NULL,
                category TEXT, usage_count INTEGER DEFAULT 0,
                last_used_at TEXT, created_at TEXT NOT NULL
            )""",
        "youtube_uploads": """
            CREATE TABLE IF NOT EXISTS youtube_uploads (
                id TEXT PRIMARY KEY, title TEXT NOT NULL, description TEXT,
                keywords_used TEXT, video_topic TEXT, video_url TEXT,
                upload_date TEXT, views INTEGER DEFAULT 0, created_by TEXT,
                created_at TEXT NOT NULL
            )""",
        "blog_posts": """
            CREATE TABLE IF NOT EXISTS blog_posts (
                id TEXT PRIMARY KEY, title_en TEXT, title_zh TEXT,
                content_en TEXT, content_zh TEXT, meta_desc_en TEXT, meta_desc_zh TEXT,
                keywords_used TEXT, blog_topic TEXT, blog_url TEXT, publish_date TEXT,
                word_count INTEGER DEFAULT 0, created_by TEXT, created_at TEXT NOT NULL
            )"""
    }

    for name, sql in tables.items():
        if is_sqlite:
            sql = sql.replace("IDENTITY_TYPE", "INTEGER PRIMARY KEY AUTOINCREMENT")
        else:
            sql = sql.replace("IDENTITY_TYPE", "SERIAL PRIMARY KEY")
        try:
            c.execute(sql)
        except Exception as e:
            print(f"创建表 {name} 出错（可能已存在）: {e}")

    # 迁移：给现有表添加新字段（仅 SQLite 需要）
    if is_sqlite:
        for col in ["owner","product_brand","product_model","requester"]:
            try: c.execute(f"ALTER TABLE kols ADD COLUMN {col} TEXT")
            except: pass

    conn.commit()
    conn.close()

def load_config():
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "r") as f:
            return json.load(f)
    return {
        "gmail_user": "cnyzq333@gmail.com",
        "gmail_password": "",
        "wecom_webhook": "",
        "wecom_enabled": False,
        "openai_key": "",
        "monitor_interval": 1
    }

def save_config(cfg):
    with open(CONFIG_PATH, "w") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)

def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

STATUS_OPTIONS = [
    "待发货",
    "已发货",
    "已收货制作中",
    "预计上线日期",
    "视频已上线",
    "已完成",
    "失联/无回复"
]

# ── Models ───────────────────────────────────────────────
class KOLCreate(BaseModel):
    name: str
    email: Optional[str] = ""
    country: Optional[str] = ""
    channel_name: Optional[str] = ""
    channel_url: Optional[str] = ""
    platform: str = "YouTube"
    tags: Optional[str] = ""
    status: str = "待发货"
    note: Optional[str] = ""
    expected_online_date: Optional[str] = ""
    video_url: Optional[str] = ""
    views: int = 0
    owner: Optional[str] = ""
    product_brand: Optional[str] = ""
    product_model: Optional[str] = ""
    requester: Optional[str] = ""

class KOLUpdate(BaseModel):
    name: Optional[str] = None
    email: Optional[str] = None
    country: Optional[str] = None
    channel_name: Optional[str] = None
    channel_url: Optional[str] = None
    platform: Optional[str] = None
    tags: Optional[str] = None
    status: Optional[str] = None
    note: Optional[str] = None
    expected_online_date: Optional[str] = None
    video_url: Optional[str] = None
    views: Optional[int] = None
    owner: Optional[str] = None
    product_brand: Optional[str] = None
    product_model: Optional[str] = None
    requester: Optional[str] = None

class ConfigUpdate(BaseModel):
    gmail_user: str
    gmail_password: str
    wecom_webhook: str
    wecom_enabled: bool
    openai_key: str
    monitor_interval: int

class EmailCheck(BaseModel):
    kol_id: str
    msg_id: str
    sender: str
    subject: str
    body: str
    date: str
    analyzed_status: Optional[str] = ""
    suggested_action: Optional[str] = ""

# ── YouTube SEO Models ──────────────────────────────────
class KeywordCreate(BaseModel):
    keyword: str
    category: Optional[str] = ""

class KeywordUpdate(BaseModel):
    keyword: Optional[str] = None
    category: Optional[str] = None

class UploadCreate(BaseModel):
    title: str
    description: str
    keywords_used: str
    video_topic: str
    video_url: Optional[str] = ""
    upload_date: Optional[str] = ""
    created_by: Optional[str] = ""

class TitleGenerateReq(BaseModel):
    topic: str
    keywords: List[str] = []

class BlogPostCreate(BaseModel):
    title_en: str
    title_zh: str
    content_en: str
    content_zh: str
    meta_desc_en: str
    meta_desc_zh: str
    keywords_used: str
    blog_topic: str
    blog_url: str = ""
    publish_date: str = ""
    word_count: int = 0
    created_by: str = ""

class BlogGenerateReq(BaseModel):
    topic: str
    keywords: List[str] = []
    lang: str = "en"  # en | zh | both

# ── API Routes ───────────────────────────────────────────

@app.get("/api/config")
def get_config():
    cfg = load_config()
    # 不返回密码明文
    cfg["gmail_password"] = "******" if cfg.get("gmail_password") else ""
    cfg["openai_key"] = "******" if cfg.get("openai_key") else ""
    cfg["qclaw_api_token"] = "******" if cfg.get("qclaw_api_token") else ""
    return cfg

@app.post("/api/config")
def update_config(body: ConfigUpdate):
    cfg = body.__dict__
    # 如果密码显示为******说明没改
    if cfg.get("gmail_password") == "******":
        old = load_config()
        cfg["gmail_password"] = old.get("gmail_password", "")
    if cfg.get("openai_key") == "******":
        old = load_config()
        cfg["openai_key"] = old.get("openai_key", "")
    if cfg.get("qclaw_api_token") == "******":
        old = load_config()
        cfg["qclaw_api_token"] = old.get("qclaw_api_token", "")
    save_config(cfg)
    return {"ok": True}

@app.get("/api/kols")
def list_kols(search: Optional[str] = None, status: Optional[str] = None, requester: Optional[str] = None, brand: Optional[str] = None, model: Optional[str] = None):
    conn = get_db()
    query = "SELECT * FROM kols WHERE 1=1"
    params = []
    if search:
        query += " AND (name LIKE ? OR email LIKE ? OR country LIKE ? OR channel_name LIKE ? OR tags LIKE ?)"
        s = f"%{search}%"
        params.extend([s, s, s, s, s])
    if status:
        query += " AND status=?"
        params.append(status)
    if requester:
        query += " AND requester=?"
        params.append(requester)
    if brand:
        query += " AND product_brand LIKE ?"
        params.append(f"%{brand}%")
    if model:
        query += " AND product_model LIKE ?"
        params.append(f"%{model}%")
    query += " ORDER BY updated_at DESC"
    rows = conn.execute(query, params).fetchall()
    conn.close()
    return [dict(r) for r in rows]

@app.get("/api/kols/{kol_id}")
def get_kol(kol_id: str):
    conn = get_db()
    row = conn.execute("SELECT * FROM kols WHERE id=?", (kol_id,)).fetchone()
    if not row:
        raise HTTPException(404, "KOL不存在")
    emails = conn.execute(
        "SELECT * FROM emails WHERE kol_id=? ORDER BY created_at DESC LIMIT 20",
        (kol_id,)
    ).fetchall()
    logs = conn.execute(
        "SELECT * FROM status_logs WHERE kol_id=? ORDER BY created_at DESC LIMIT 20",
        (kol_id,)
    ).fetchall()
    conn.close()
    d = dict(row)
    d["emails"] = [dict(e) for e in emails]
    d["logs"] = [dict(l) for l in logs]
    return d

@app.post("/api/kols")
def create_kol(body: KOLCreate):
    conn = get_db()
    kol_id = "KOL-" + datetime.now().strftime("%Y%m%d") + "-" + str(uuid.uuid4())[:6].upper()
    now = now_str()
    conn.execute("""
        INSERT INTO kols (id, name, email, country, channel_name, channel_url, platform,
            tags, status, note, expected_online_date, video_url, views, owner, product_brand,
            product_model, requester, created_at, updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (kol_id, body.name, body.email, body.country, body.channel_name,
          body.channel_url, body.platform, body.tags, body.status, body.note,
          body.expected_online_date, body.video_url, body.views, body.owner,
          body.product_brand, body.product_model, body.requester, now, now))
    conn.execute(
        "INSERT INTO status_logs (kol_id, old_status, new_status, reason, created_at) VALUES (?,?,?,?,?)",
        (kol_id, "", body.status, "创建记录", now)
    )
    conn.commit()
    conn.close()
    return {"id": kol_id}

@app.put("/api/kols/{kol_id}")
def update_kol(kol_id: str, body: KOLUpdate):
    conn = get_db()
    row = conn.execute("SELECT * FROM kols WHERE id=?", (kol_id,)).fetchone()
    if not row:
        raise HTTPException(404, "KOL不存在")
    old = dict(row)
    now = now_str()
    updates = []
    params = []
    for field in ["name","email","country","channel_name","channel_url","platform",
                  "tags","status","note","expected_online_date","video_url","views",
                  "owner","product_brand","product_model","requester"]:
        val = getattr(body, field, None)
        if val is not None:
            updates.append(f"{field}=?")
            params.append(val)
    updates.append("updated_at=?")
    params.append(now)
    params.append(kol_id)
    conn.execute(f"UPDATE kols SET {','.join(updates)} WHERE id=?", params)

    new_status = body.status if body.status else old["status"]
    if body.status and body.status != old["status"]:
        conn.execute(
            "INSERT INTO status_logs (kol_id, old_status, new_status, reason, created_at) VALUES (?,?,?,?,?)",
            (kol_id, old["status"], body.status, body.note or "手动更新", now)
        )
    conn.commit()
    conn.close()
    return {"ok": True}

@app.delete("/api/kols/{kol_id}")
def delete_kol(kol_id: str):
    conn = get_db()
    conn.execute("DELETE FROM kols WHERE id=?", (kol_id,))
    conn.commit()
    conn.close()
    return {"ok": True}

@app.get("/api/status-options")
def get_status_options():
    return STATUS_OPTIONS

@app.get("/api/filters")
def get_filters():
    """获取所有筛选选项（需求提出人、品牌、型号）"""
    conn = get_db()
    requesters = [r[0] for r in conn.execute("SELECT DISTINCT requester FROM kols WHERE requester IS NOT NULL AND requester != '' ORDER BY requester").fetchall()]
    brands = [r[0] for r in conn.execute("SELECT DISTINCT product_brand FROM kols WHERE product_brand IS NOT NULL AND product_brand != '' ORDER BY product_brand").fetchall()]
    models = [r[0] for r in conn.execute("SELECT DISTINCT product_model FROM kols WHERE product_model IS NOT NULL AND product_model != '' ORDER BY product_model").fetchall()]
    conn.close()
    return {"requesters": requesters, "brands": brands, "models": models}

@app.get("/api/stats")
def get_stats():
    conn = get_db()
    total_row = conn.execute("SELECT COUNT(*) as cnt FROM kols").fetchone()
    total = getattr(total_row, "cnt", total_row[0] if total_row else 0)
    by_status = conn.execute(
        "SELECT status, COUNT(*) as cnt FROM kols GROUP BY status"
    ).fetchall()
    by_country = conn.execute(
        "SELECT country, COUNT(*) as cnt FROM kols WHERE country != '' GROUP BY country"
    ).fetchall()
    by_platform = conn.execute(
        "SELECT platform, COUNT(*) as cnt FROM kols GROUP BY platform"
    ).fetchall()
    conn.close()
    return {
        "total": total,
        "by_status": {r["status"]: r["cnt"] for r in by_status},
        "by_country": {r["country"]: r["cnt"] for r in by_country},
        "by_platform": {r["platform"]: r["cnt"] for r in by_platform}
    }

# ── SEO Keywords API ─────────────────────────────────────
@app.get("/api/seo/keywords")
def list_keywords(search: Optional[str] = None, category: Optional[str] = None):
    conn = get_db()
    query = "SELECT * FROM seo_keywords WHERE 1=1"
    params = []
    if search:
        query += " AND keyword LIKE ?"
        params.append(f"%{search}%")
    if category:
        query += " AND category=?"
        params.append(category)
    query += " ORDER BY usage_count DESC, keyword ASC"
    rows = conn.execute(query, params).fetchall()
    # 统计总使用次数
    total_count = conn.execute("SELECT SUM(usage_count) FROM seo_keywords").fetchone()[0] or 0
    categories = [r[0] for r in conn.execute(
        "SELECT DISTINCT category FROM seo_keywords WHERE category IS NOT NULL AND category != '' ORDER BY category"
    ).fetchall()]
    conn.close()
    return {
        "keywords": [dict(r) for r in rows],
        "total_usage_count": total_count,
        "categories": categories
    }

@app.post("/api/seo/keywords")
def add_keyword(body: KeywordCreate):
    conn = get_db()
    now = now_str()
    try:
        conn.execute(
            "INSERT INTO seo_keywords (keyword, category, usage_count, created_at) VALUES (?,?,0,?)",
            (body.keyword.strip(), body.category or "", now)
        )
        conn.commit()
        row = conn.execute("SELECT lastval()").fetchone() if _is_pg else conn.execute("SELECT last_insert_rowid()").fetchone()
        new_id = row[0] if hasattr(row, "__iter__") else row
        conn.close()
        return {"ok": True, "id": new_id}
    except Exception as e:
        conn.close()
        if "UNIQUE" in str(e):
            raise HTTPException(400, "关键词已存在")
        raise HTTPException(500, str(e))

@app.put("/api/seo/keywords/{kid}")
def update_keyword(kid: int, body: KeywordUpdate):
    conn = get_db()
    conn.execute("UPDATE seo_keywords SET keyword=?, category=? WHERE id=?",
                 (body.keyword.strip() if body.keyword else "", body.category or "", kid))
    conn.commit()
    conn.close()
    return {"ok": True}

@app.delete("/api/seo/keywords/{kid}")
def delete_keyword(kid: int):
    conn = get_db()
    conn.execute("DELETE FROM seo_keywords WHERE id=?", (kid,))
    conn.commit()
    conn.close()
    return {"ok": True}

@app.post("/api/seo/keywords/batch")
def batch_add_keywords(body: dict):
    """批量导入关键词（每行一个）"""
    text = body.get("text", "")
    category = body.get("category", "")
    keywords = [k.strip() for k in text.split("\n") if k.strip()]
    conn = get_db()
    now = now_str()
    added = skipped = 0
    for kw in keywords:
        try:
            conn.execute(
                "INSERT INTO seo_keywords (keyword, category, usage_count, created_at) VALUES (?,?,0,?)",
                (kw, category, now)
            )
            added += 1
        except:
            skipped += 1
    conn.commit()
    conn.close()
    return {"ok": True, "added": added, "skipped": skipped}

@app.post("/api/seo/keywords/increment")
def increment_usage(body: dict):
    """更新关键词使用次数（记录生成标题被采用时调用）"""
    keyword_ids = body.get("keyword_ids", [])
    conn = get_db()
    now = now_str()
    for kid in keyword_ids:
        conn.execute(
            "UPDATE seo_keywords SET usage_count=usage_count+1, last_used_at=? WHERE id=?",
            (now, kid)
        )
    conn.commit()
    conn.close()
    return {"ok": True}

# ── Blog Posts API ──────────────────────────────────────
@app.get("/api/blog")
def list_blog_posts(search: Optional[str] = None):
    conn = get_db()
    query = "SELECT * FROM blog_posts WHERE 1=1"
    params = []
    if search:
        query += " AND (title_en LIKE ? OR title_zh LIKE ? OR blog_topic LIKE ?)"
        s = f"%{search}%"
        params.extend([s, s, s])
    query += " ORDER BY created_at DESC"
    rows = conn.execute(query, params).fetchall()
    conn.close()
    return [dict(r) for r in rows]

@app.get("/api/blog/{bid}")
def get_blog_post(bid: str):
    conn = get_db()
    row = conn.execute("SELECT * FROM blog_posts WHERE id=?", (bid,)).fetchone()
    if not row:
        raise HTTPException(404, "记录不存在")
    conn.close()
    return dict(row)

@app.post("/api/blog")
def create_blog_post(body: BlogPostCreate):
    uid = "BL-" + datetime.now().strftime("%Y%m%d") + "-" + str(uuid.uuid4())[:6].upper()
    now = now_str()
    conn = get_db()
    conn.execute("""
        INSERT INTO blog_posts (id, title_en, title_zh, content_en, content_zh,
            meta_desc_en, meta_desc_zh, keywords_used, blog_topic, blog_url,
            publish_date, word_count, created_by, created_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (uid, body.title_en, body.title_zh, body.content_en, body.content_zh,
          body.meta_desc_en, body.meta_desc_zh, body.keywords_used, body.blog_topic,
          body.blog_url or "", body.publish_date or now[:10], body.word_count,
          body.created_by or "", now))
    conn.commit()
    conn.close()
    return {"ok": True, "id": uid}

@app.put("/api/blog/{bid}")
def update_blog_post(bid: str, body: BlogPostCreate):
    now = now_str()
    conn = get_db()
    row = conn.execute("SELECT id FROM blog_posts WHERE id=?", (bid,)).fetchone()
    if not row:
        raise HTTPException(404, "记录不存在")
    conn.execute("""
        UPDATE blog_posts SET title_en=?, title_zh=?, content_en=?, content_zh=?,
            meta_desc_en=?, meta_desc_zh=?, keywords_used=?, blog_topic=?,
            blog_url=?, publish_date=?, word_count=?, created_by=? WHERE id=?
    """, (body.title_en, body.title_zh, body.content_en, body.content_zh,
          body.meta_desc_en, body.meta_desc_zh, body.keywords_used, body.blog_topic,
          body.blog_url or "", body.publish_date or now[:10], body.word_count,
          body.created_by or "", bid))
    conn.commit()
    conn.close()
    return {"ok": True}

@app.delete("/api/blog/{bid}")
def delete_blog_post(bid: str):
    conn = get_db()
    conn.execute("DELETE FROM blog_posts WHERE id=?", (bid,))
    conn.commit()
    conn.close()
    return {"ok": True}

# ── Blog SEO Generation via qclaw ────────────────────────
@app.post("/api/blog/generate")
async def generate_blog_content(req: BlogGenerateReq):
    """生成博客标题、Meta描述和正文（中英双语）"""
    import httpx, re

    kw_list = ", ".join(req.keywords) if req.keywords else "无"

    if req.lang == "zh":
        prompt = (
            f"你是一个SEO博客写作专家。请根据主题生成一篇中文SEO博客的标题、Meta描述和正文内容。\n\n"
            f"博客主题：{req.topic.strip()}\n"
            f"SEO关键词：{kw_list}\n\n"
            f"要求：\n"
            f"1. 标题：SEO友好，35-60字符，含主关键词，有吸引力\n"
            f"2. Meta描述：120-160字符，自然融入关键词，促使用户点击\n"
            f"3. 正文：800-1200字，分3-4个段落，包含小标题（H2），自然融入所有关键词，\n"
            f"   关键词密度适中，有实质内容，避免堆砌\n"
            f"4. 在正文末尾添加关键词标签行（用逗号分隔）\n"
            f"5. 直接输出JSON格式，不要任何其他文字：\n"
            f'{{"title":"标题","meta_desc":"Meta描述","content":"正文内容（包含小标题）","word_count":约数字}}'
        )
    elif req.lang == "en":
        prompt = (
            f"You are an SEO blog writing expert. Generate an English SEO blog title, meta description, and full content.\n\n"
            f"Blog Topic: {req.topic.strip()}\n"
            f"SEO Keywords: {kw_list}\n\n"
            f"Requirements:\n"
            f"1. Title: SEO-friendly, 35-60 chars, include primary keyword, compelling\n"
            f"2. Meta Description: 120-160 chars, naturally integrate keywords, CTA\n"
            f"3. Content: 800-1200 words, 3-4 paragraphs with H2 subheadings, naturally integrate all keywords\n"
            f"4. End with a keyword tags line (comma-separated)\n"
            f"5. Output ONLY valid JSON, no other text:\n"
            f'{{"title":"Title text","meta_desc":"Meta description","content":"Full content with H2 headings","word_count":number}}'
        )
    else:  # both
        prompt = (
            f"You are an SEO blog writing expert. Generate a bilingual (English + Chinese) SEO blog post.\n\n"
            f"Blog Topic: {req.topic.strip()}\n"
            f"SEO Keywords: {kw_list}\n\n"
            f"Output format (JSON only, no other text):\n"
            f'{{\n'
            f'  "en": {{"title":"English Title (35-60 chars)","meta_desc":"English meta 120-160 chars","content":"English content 800-1200 words, H2 headings, keyword-rich","word_count":number}},\n'
            f'  "zh": {{"title":"中文标题 (35-60字符)","meta_desc":"中文Meta描述 120-160字符","content":"中文正文 800-1200字，含H2小标题，自然融入关键词","word_count":number}}\n'
            f'}}\n\n'
            f"Rules:\n"
            f"- English and Chinese versions should cover the same topics\n"
            f"- Keywords density: natural, 1-3% per keyword\n"
            f"- Include H2 subheadings in content (use ## H2 format)\n"
            f"- End content with keyword tags line"
        )

    cfg = load_config()
    token = cfg.get("qclaw_api_token", "").strip()

    if token:
        try:
            async with httpx.AsyncClient(timeout=60) as client:
                resp = await client.post(
                    "http://localhost:28789/v1/chat/completions",
                    json={
                        "model": "qclaw/modelroute",
                        "messages": [{"role": "user", "content": prompt}],
                        "max_tokens": 2000,
                        "temperature": 0.8
                    },
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {token}"
                    }
                )
                if resp.status_code == 200:
                    result = resp.json()
                    content = result.get("choices", [{}])[0].get("message", {}).get("content", "")
                    match = re.search(r'\{.*\}', content, re.DOTALL)
                    if match:
                        import json as json_mod
                        return json_mod.loads(match.group())
                elif resp.status_code == 401:
                    return {"error": "qclaw API Token 无效，请在设置中更新"}
                else:
                    return {"error": f"qclaw API 错误: {resp.status_code}"}
        except Exception as e:
            return {"error": f"连接 qclaw 失败: {e}"}

    return {
        "error": "qclaw_api_token_not_set",
        "message": "请先在设置页面配置 qclaw API Token"
    }

# ── YouTube Uploads API ──────────────────────────────────
@app.get("/api/uploads")
def list_uploads(search: Optional[str] = None):
    conn = get_db()
    query = "SELECT * FROM youtube_uploads WHERE 1=1"
    params = []
    if search:
        query += " AND (title LIKE ? OR video_topic LIKE ?)"
        s = f"%{search}%"
        params.extend([s, s])
    query += " ORDER BY created_at DESC"
    rows = conn.execute(query, params).fetchall()
    conn.close()
    return [dict(r) for r in rows]

@app.get("/api/uploads/{uid}")
def get_upload(uid: str):
    conn = get_db()
    row = conn.execute("SELECT * FROM youtube_uploads WHERE id=?", (uid,)).fetchone()
    if not row:
        raise HTTPException(404, "记录不存在")
    conn.close()
    return dict(row)

@app.post("/api/uploads")
def create_upload(body: UploadCreate):
    uid = "YT-" + datetime.now().strftime("%Y%m%d") + "-" + str(uuid.uuid4())[:6].upper()
    now = now_str()
    conn = get_db()
    conn.execute("""
        INSERT INTO youtube_uploads (id, title, description, keywords_used, video_topic,
            video_url, upload_date, views, created_by, created_at)
        VALUES (?,?,?,?,?,?,?,?,?,?)
    """, (uid, body.title, body.description, body.keywords_used, body.video_topic,
          body.video_url or "", body.upload_date or now[:10], 0,
          body.created_by or "", now))
    conn.commit()
    conn.close()
    return {"ok": True, "id": uid}

@app.delete("/api/uploads/{uid}")
def delete_upload(uid: str):
    conn = get_db()
    conn.execute("DELETE FROM youtube_uploads WHERE id=?", (uid,))
    conn.commit()
    conn.close()
    return {"ok": True}

# ── Title Generation via qclaw gateway ──────────────────
_GEN_TASK_DIR = os.path.join(BASE_DIR, ".gen_tasks")
os.makedirs(_GEN_TASK_DIR, exist_ok=True)

@app.post("/api/seo/generate")
async def generate_title_description(req: TitleGenerateReq):
    """生成 YouTube Shorts 标题和描述"""
    import httpx
    import re

    kw_context = ""
    if req.keywords:
        kw_list = ", ".join(req.keywords)
        kw_context = f"\n以下SEO关键词供参考（使用时自然融入，不要堆砌）：{kw_list}"

    prompt = (
        f"你是一个YouTube Shorts SEO专家。请根据视频主题，生成3个吸引人的英文标题和对应的描述。\n\n"
        f"视频主题/大纲：{req.topic.strip()}\n"
        f"SEO关键词：{', '.join(req.keywords) if req.keywords else '无'}{kw_context}\n\n"
        f"要求：\n"
        f"1. 标题：简洁有力（60字符内），含数字或悬念感，适合Shorts算法推荐\n"
        f"2. 每个标题配套一段描述（2-3句，自然融入关键词，可读性强）\n"
        f"3. 描述末尾固定包含 #shorts #youtubeshorts 标签\n"
        f"4. 直接输出JSON格式，不要任何其他文字：\n"
        f'{{"titles":[{{"text":"标题1","emoji":"🎬"}},{{"text":"标题2","emoji":"💡"}},{{"text":"标题3","emoji":"🔥"}}],"descriptions":[{{"text":"描述1（对应标题1）"}},{{"text":"描述2（对应标题2）"}},{{"text":"描述3（对应标题3）"}}]}}'
    )

    # 从 config 读取 qclaw API token
    cfg = load_config()
    token = cfg.get("qclaw_api_token", "").strip()

    if token:
        # 直接调 qclaw gateway
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                resp = await client.post(
                    "http://localhost:28789/v1/chat/completions",
                    json={
                        "model": "qclaw/modelroute",
                        "messages": [{"role": "user", "content": prompt}],
                        "max_tokens": 600,
                        "temperature": 0.85
                    },
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {token}"
                    }
                )
                if resp.status_code == 200:
                    result = resp.json()
                    content = result.get("choices", [{}])[0].get("message", {}).get("content", "")
                    match = re.search(r'\{.*\}', content, re.DOTALL)
                    if match:
                        import json as json_mod
                        return json_mod.loads(match.group())
                elif resp.status_code == 401:
                    return {"error": "qclaw API Token 无效，请在设置中更新"}
                else:
                    return {"error": f"qclaw API 错误: {resp.status_code}"}
        except Exception as e:
            return {"error": f"连接 qclaw 失败: {e}"}

    # 无 token：返回提示，告知用户去设置
    return {
        "error": "qclaw_api_token_not_set",
        "message": "请先在设置页面配置 qclaw API Token",
        "titles": [
            {"text": f"{req.topic[:50]} - Must Watch!", "emoji": "🎬"},
            {"text": f"This {req.topic[:30]} changed everything", "emoji": "🔥"},
            {"text": f"Don't miss this {req.topic[:30]}", "emoji": "⚠️"}
        ],
        "descriptions": [
            {"text": f"Full review of {req.topic[:50]}. #shorts #youtubeshorts"},
            {"text": f"My honest take on {req.topic[:50]}. #shorts #youtubeshorts"},
            {"text": f"Everything about {req.topic[:50]} you need to know. #shorts #youtubeshorts"}
        ]
    }

class ConfigUpdate(BaseModel):
    gmail_user: str
    gmail_password: str
    wecom_webhook: str
    wecom_enabled: bool
    openai_key: str
    monitor_interval: int
    qclaw_api_token: Optional[str] = ""

# ── Email Integration ────────────────────────────────────
@app.post("/api/emails/analyze")
async def analyze_and_link_email(body: EmailCheck):
    """手动录入邮件并AI分析"""
    conn = get_db()
    now = now_str()
    conn.execute("""
        INSERT INTO emails (kol_id, msg_id, sender, subject, body, date, analyzed_status, created_at)
        VALUES (?,?,?,?,?,?,?,?)
    """, (body.kol_id, body.msg_id, body.sender, body.subject, body.body, body.date,
          body.analyzed_status or "", now))
    if body.analyzed_status:
        conn.execute(
            "UPDATE kols SET last_email_date=?, last_email_content=?, updated_at=? WHERE id=?",
            (body.date, body.body[:500], now, body.kol_id)
        )
    conn.commit()
    conn.close()
    return {"ok": True}

# ── Serve Frontend ───────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
async def serve_frontend():
    html_path = os.path.join(BASE_DIR, "index.html")
    with open(html_path, "r", encoding="utf-8") as f:
        return f.read()

async def background_monitor():
    """后台邮件监控，每分钟运行一次"""
    import asyncio, imaplib, ssl, certifi, email as email_lib, httpx, re
    from datetime import datetime
    from email.header import decode_header

    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    DB_PATH = os.path.join(BASE_DIR, "kol_monitor.db")
    CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
    STATE_PATH = os.path.join(BASE_DIR, "email_state.json")

    def load_c():
        if os.path.exists(CONFIG_PATH):
            with open(CONFIG_PATH) as f:
                return json.load(f)
        return {}

    def save_state(s):
        with open(STATE_PATH, "w") as f:
            json.dump(s, f, ensure_ascii=False, indent=2)

    def load_state():
        if os.path.exists(STATE_PATH):
            with open(STATE_PATH) as f:
                return json.load(f)
        return {"last_check": "", "processed_ids": []}

    def now_s():
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def decode_str(s):
        if not s: return ""
        parts = decode_header(s)
        result = ""
        for part, enc in parts:
            if isinstance(part, bytes):
                result += part.decode(enc or 'utf-8', errors='ignore')
            else:
                result += part
        return result

    def get_body(msg):
        if msg.is_multipart():
            for p in msg.walk():
                if p.get_content_type() == 'text/plain':
                    raw = p.get_payload(decode=True)
                    if raw is None: return ""
                    return raw.decode(p.get_content_charset() or 'utf-8', errors='ignore')[:3000]
        else:
            raw = msg.get_payload(decode=True)
            if raw is None: return ""
            return raw.decode(msg.get_content_charset() or 'utf-8', errors='ignore')[:3000]
        return ""

    async def analyze_with_ai(subject, body, kol_name=""):
        """用火山引擎 API 分析邮件内容判断状态"""
        prompt = f"""分析这封KOL合作邮件，判断当前进度状态。

KOL: {kol_name or "未知"}
主题: {subject}
正文:
{body[:1500]}

从以下状态选最合适的（只选一个）：
- 待发货
- 已发货  
- 已收货制作中
- 预计上线日期
- 视频已上线
- 已完成
- 失联/无回复

同时提取信息（如果有）：
- 预计上线日期（格式YYYY-MM-DD）
- 视频链接

用JSON回复，格式：
{{"status":"状态","expected_date":"日期或空","video_url":"链接或空","reason":"10字内判断依据"}}

只回复JSON，无其他内容。"""

        try:
            # 从配置读取 API Key
            cfg = load_c()
            openai_key = cfg.get("openai_key", "")
            if not openai_key or openai_key == "******":
                return (None, "", "", "")
            
            import httpx
            async with httpx.AsyncClient(timeout=30) as client:
                # 火山引擎 API endpoint（OpenAI 兼容）
                resp = await client.post(
                    "https://ark.cn-beijing.volces.com/api/v3/chat/completions",
                    json={
                        "model": "ep-20250326130632-wmnmw",  # 火山引擎的模型 ID
                        "messages": [{"role": "user", "content": prompt}],
                        "max_tokens": 200,
                        "temperature": 0.3
                    },
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {openai_key}"
                    }
                )
                if resp.status_code == 200:
                    result = resp.json()
                    text = result.get("choices", [{}])[0].get("message", {}).get("content", "")
                    # 解析 JSON
                    import json as json_mod
                    text = text.strip().replace("```json", "").replace("```", "").strip()
                    data = json_mod.loads(text)
                    return (data.get("status"), data.get("expected_date", ""), data.get("video_url", ""), data.get("reason", ""))
                else:
                    print(f"火山引擎 API 错误: {resp.status_code} - {resp.text[:200]}")
        except Exception as e:
            print(f"AI分析失败: {e}")
        return (None, "", "", "")

    def analyze(text):
        """备用：基于规则的分析（AI失败时用）"""
        text = text.lower()
        # 视频已上线
        if any(k in text for k in ["video uploaded","video is up","published","上线","已发布","veröffentlicht","video veröffentlicht","アップロード","投稿済み"]):
            urls = re.findall(r'https?://[^\s<>"{}|\\^`\[\]]+', text)
            vu = next((u for u in urls if any(x in u for x in ['youtube','tiktok','youtu.be'])), "")
            return ("视频已上线", "", vu, "视频已发布")
        # 已收货
        if any(k in text for k in [
            "received","got it","package arrived","已收到","收货","arrived",
            "样品已收","收到了样品","收到了","收到了货","received the sample","received the product",
            # 德语
            "erhalten","angekommen","paket erhalten","habe bekommen","würde erhalten","sample erhalten",
            # 日语
            "受け取りました","届きました","受け取り","商品が届き","サンプルを受け取り"
        ]):
            return ("已收货制作中", "", "", "确认收货")
        # 已发货
        if any(k in text for k in ["shipped","tracking","发货","sent via","versandt","versand","発送","出荷"]):
            return ("已发货", "", "", "物流中")
        # 预计上线
        if any(k in text for k in ["expected","will upload","schedule","预计","计划","geplant","wird hochladen","予定","アップロード予定"]):
            dm = re.search(r'(\d{1,2}[/-]\d{1,2}[/-]\d{2,4})', text)
            return ("预计上线日期", dm.group(1) if dm else "", "", "告知预计时间")
        # 失联
        if any(k in text for k in ["no response","unresponsive","ghosted","无回复","失联","keine antwort","keine rückmeldung","返信なし","連絡がない"]):
            return ("失联/无回复", "", "", "KOL失联")
        return (None, "", "", "")

    async def send_wecom(msg):
        cfg = load_c()
        if not cfg.get("wecom_enabled") or not cfg.get("wecom_webhook"):
            return
        try:
            async with httpx.AsyncClient(timeout=5) as c:
                await c.post(cfg["wecom_webhook"], json={
                    "msgtype": "markdown", "markdown": {"content": msg}
                })
        except: pass

    async def check_once():
        cfg = load_c()
        pw = cfg.get("gmail_password", "")
        if not pw: return
        state = load_state()
        ctx = ssl.create_default_context(cafile=certifi.where())
        try:
            mail = imaplib.IMAP4_SSL('imap.gmail.com', 993, ssl_context=ctx)
            mail.login(cfg["gmail_user"], pw)
            mail.select('INBOX')
            _, msgs = mail.search(None, 'SINCE', datetime.now().strftime("%d-%b-%Y"))
            new_ids = msgs[0].split()
            if not new_ids: mail.logout(); return

            conn = sqlite3.connect(DB_PATH)
            conn.row_factory = sqlite3.Row
            kols_by_email = {
                r["email"].lower(): dict(r)
                for r in conn.execute("SELECT id, name, email FROM kols WHERE email != ''").fetchall()
            }
            processed = state.get("processed_ids", [])
            count = 0
            updated = []

            for uid in reversed(new_ids):
                msg_id = uid.decode()
                if msg_id in processed: continue
                _, data = mail.fetch(uid, '(RFC822)')
                msg = email_lib.message_from_bytes(data[0][1])
                sender = decode_str(msg['From'])
                subject = decode_str(msg['Subject'])
                date_str = decode_str(msg['Date'])
                body = get_body(msg)
                if not body.strip(): continue

                matched = None
                for ke, kol in kols_by_email.items():
                    if ke and ke in sender.lower():
                        matched = kol; break

                # 先用 AI 分析，失败再用规则
                kol_name = matched.get("name", "") if matched else ""
                status, exp_d, vu, key_info = await analyze_with_ai(subject, body, kol_name)
                if not status:
                    # AI 失败或无法判断，用规则匹配
                    status, exp_d, vu, key_info = analyze(subject + " " + body)
                    if status:
                        key_info = f"[规则] {key_info}"
                else:
                    key_info = f"[AI] {key_info}"

                conn.execute("""
                    INSERT INTO emails (kol_id, msg_id, sender, subject, body, date, analyzed_status, created_at)
                    VALUES (?,?,?,?,?,?,?,?)
                """, (matched["id"] if matched else "", msg_id, sender, subject, body,
                      date_str, status or "", now_s()))

                if matched and status:
                    old_row = conn.execute("SELECT status FROM kols WHERE id=?", (matched["id"],)).fetchone()
                    old_s = old_row["status"] if old_row else ""
                    if status != old_s:
                        conn.execute(
                            "INSERT INTO status_logs (kol_id, old_status, new_status, reason, created_at) VALUES (?,?,?,?,?)",
                            (matched["id"], old_s, status, f"邮件AI分析：{key_info}", now_s())
                        )
                        conn.execute("""
                            UPDATE kols SET status=?, last_email_date=?, last_email_content=?,
                                expected_online_date=COALESCE(NULLIF(?,''), expected_online_date),
                                video_url=COALESCE(NULLIF(?,''), video_url), updated_at=? WHERE id=?
                        """, (status, date_str, body[:500], exp_d, vu, now_s(), matched["id"]))
                        emoji_map = {"已发货":"📦","已收货制作中":"🎬","预计上线日期":"📅",
                                     "视频已上线":"🎉","已完成":"✅","失联/无回复":"⚠️"}
                        await send_wecom(
                            f"## {emoji_map.get(status,'🔔')} KOL状态更新\n"
                            f"> **KOL：** {matched['name']}\n"
                            f"> **新状态：** {status}\n"
                            f"> **邮件摘要：** {key_info}\n"
                            f"> **主题：** {subject[:60]}\n\n"
                            f"登录 http://localhost:8877 查看详情 👆"
                        )
                        updated.append(matched['name'])
                    else:
                        conn.execute("UPDATE kols SET last_email_date=?, last_email_content=?, updated_at=? WHERE id=?",
                                      (date_str, body[:500], now_s(), matched["id"]))

                processed.append(msg_id)
                count += 1

            state["processed_ids"] = processed[-500:]
            save_state(state)
            conn.commit()
            conn.close()
            mail.logout()
            if updated:
                print(f"[{now_s()}] 邮件监控：分析了{count}封新邮件，更新了{len(updated)}个KOL：{updated}")

        except Exception as e:
            print(f"[{now_s()}] 邮件监控出错: {e}")

    # 启动后等待10秒，然后每60秒运行一次
    await asyncio.sleep(10)
    print(f"[{now_s()}] 邮件监控已启动（每60秒检查一次）")
    while True:
        await check_once()
        await asyncio.sleep(60)

@app.on_event("startup")
async def startup():
    asyncio.create_task(background_monitor())
    # 初始化 YouTube SEO 关键词库（默认便携屏相关）
    _seed_seo_keywords()

def _seed_seo_keywords():
    """仅在关键词库为空时写入初始数据"""
    conn = get_db()
    try:
        row = conn.execute("SELECT COUNT(*) as cnt FROM seo_keywords").fetchone()
        count = row["cnt"] if hasattr(row, "cnt") else row[0]
    except:
        count = 0
    if count > 0:
        conn.close()
        return
    now = now_str()
    keywords = [
        # Portable Monitor / 便携屏
        ("portable monitor", "便携屏"),
        ("usb-c monitor", "便携屏"),
        ("portable display", "便携屏"),
        ("external monitor", "外接显示器"),
        ("second screen", "副屏"),
        ("dual screen setup", "双屏"),
        ("laptop screen extender", "笔记本扩展"),
        ("1080p portable", "分辨率"),
        ("4K portable monitor", "分辨率"),
        ("touch screen portable", "触控"),
        ("portable gaming monitor", "游戏"),
        ("Nintendo Switch portable", "游戏"),
        ("Steam Deck companion", "游戏"),
        ("PS5 portable display", "游戏"),
        ("xbox portable screen", "游戏"),
        ("budget portable monitor", "价格"),
        ("affordable monitor", "价格"),
        ("premium portable display", "价格"),
        ("travel monitor", "场景"),
        ("business portable", "场景"),
        ("work from anywhere", "场景"),
        ("digital nomad setup", "场景"),
        ("minimal desk setup", "场景"),
        ("portable for MacBook", "兼容性"),
        ("USB-C hub monitor", "兼容性"),
        ("HDMI portable", "兼容性"),
        ("plug and play", "易用性"),
        ("no driver needed", "易用性"),
        ("review", "内容类型"),
        ("unboxing", "内容类型"),
        ("setup tutorial", "内容类型"),
        ("how to connect", "内容类型"),
        ("best portable 2025", "内容类型"),
        # Blog SEO 关键词
        ("best portable monitor", "评测推荐"),
        ("how to choose portable monitor", "选购指南"),
        ("portable monitor for productivity", "效率"),
        ("portable monitor comparison", "对比评测"),
        ("portable monitor brands", "品牌"),
        ("portable monitor buying guide", "选购指南"),
        ("portable monitor benefits", "优势"),
        ("portable monitor vs tablet", "对比"),
        ("best portable monitor 2025", "评测推荐"),
        ("portable monitor for developers", "场景"),
        ("portable monitor for designers", "场景"),
        ("portable monitor for travelers", "场景"),
    ]
    for kw, cat in keywords:
        try:
            conn.execute(
                "INSERT INTO seo_keywords (keyword, category, usage_count, created_at) VALUES (?,?,0,?)",
                (kw, cat, now)
            )
        except: pass
    conn.commit()
    conn.close()
    print(f"[{now_str()}] SEO关键词库已初始化（{len(keywords)} 条）")

if __name__ == "__main__":
    import uvicorn
    init_db()
    print("\n🚀 KOL进度监控系统启动中...")
    print("📍 本地访问: http://localhost:8877")
    print("📧 邮件监控：每60秒自动检查Gmail")
    print("按 Ctrl+C 停止\n")
    uvicorn.run(app, host="0.0.0.0", port=8877)
