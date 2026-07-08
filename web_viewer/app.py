#!/usr/bin/env python3
"""
trace-llm-proxy Web 查看器

将 traces/ 目录的 NDJSON 日志导入 SQLite 并启动 Web 浏览界面。
支持筛选、搜索、分组统计、详情查看。

启动:
  python3 web_viewer/app.py

第一次启动会自动从 traces/ 目录导入数据到 SQLite，
后续启动直接读 SQLite，速度很快。

权限问题:
  traces/ 文件如果不可读，可先用 Docker 修复:
    docker compose run --rm trace-llm-proxy chmod 644 /app/traces/*.ndjson
  或手动 chmod。
"""

import argparse
import csv
import json
import os
import re
import sqlite3
import sys
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime
from io import StringIO
from pathlib import Path

import flask

# --------------- config ---------------

DEFAULT_TRACE_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "traces")
DEFAULT_DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "traces.db")
DEFAULT_PORT = 8081

# --------------- schema ---------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS traces (
    row_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    trace_id        TEXT,
    started_at      TEXT,
    ended_at        TEXT,
    duration_ms     INTEGER,
    method          TEXT,
    path            TEXT,
    query           TEXT,
    status          INTEGER,
    error           TEXT,
    model           TEXT,
    stream          INTEGER,
    auth_hash       TEXT,
    client_ip       TEXT,
    user_agent      TEXT,
    request_bytes   INTEGER,
    response_bytes  INTEGER,
    request_content_type  TEXT,
    response_content_type TEXT,
    request_body    TEXT,
    response_body   TEXT,
    usage_json      TEXT,
    provider_metadata_json TEXT,
    extra_json      TEXT,
    session_id      TEXT,
    source_file     TEXT,
    source_line     INTEGER
);

CREATE INDEX IF NOT EXISTS idx_model       ON traces(model);
CREATE INDEX IF NOT EXISTS idx_status      ON traces(status);
CREATE INDEX IF NOT EXISTS idx_path        ON traces(path);
CREATE INDEX IF NOT EXISTS idx_started_at  ON traces(started_at);
CREATE INDEX IF NOT EXISTS idx_duration_ms ON traces(duration_ms);
CREATE INDEX IF NOT EXISTS idx_auth_hash   ON traces(auth_hash);
CREATE INDEX IF NOT EXISTS idx_error       ON traces(error);
CREATE INDEX IF NOT EXISTS idx_session_id ON traces(session_id);
"""

# --------------- importer ---------------

def safe_int(v):
    try:
        return int(v)
    except (ValueError, TypeError):
        return None

def import_traces(trace_dir, db_path, progress_callback=None):
    """从 NDJSON 文件导入到 SQLite。"""
    ndjson_files = sorted(Path(trace_dir).glob("trace-*.ndjson"))
    if not ndjson_files:
        print("No trace-*.ndjson files found in", trace_dir, file=sys.stderr)
        return

    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA)
    conn.execute("DELETE FROM traces")
    conn.commit()

    total_rows = 0
    for fpath in ndjson_files:
        try:
            with open(fpath, "r", encoding="utf-8") as fh:
                for lineno, line in enumerate(fh, start=1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        continue

                    # Extract request_body / response_body as JSON string
                    req_body = rec.get("request_body")
                    resp_body = rec.get("response_body")
                    usage = rec.get("usage")
                    provider_meta = rec.get("provider_metadata")
                    extra = rec.get("extra")
                    # Extract session_id from request_body or top-level field
                    session_id = None
                    if isinstance(req_body, dict) and req_body.get("session_id"):
                        session_id = req_body["session_id"]
                    elif rec.get("session_id"):
                        session_id = rec["session_id"]

                    stream_val = rec.get("stream")
                    if stream_val is True:
                        stream_int = 1
                    elif stream_val is False:
                        stream_int = 0
                    else:
                        stream_int = None

                    conn.execute("""
                        INSERT INTO traces (
                            trace_id, started_at, ended_at, duration_ms,
                            method, path, query, status, error, model, stream,
                            auth_hash, client_ip, user_agent,
                            request_bytes, response_bytes,
                            request_content_type, response_content_type,
                            request_body, response_body,
                            usage_json, provider_metadata_json, extra_json,
                            session_id,
                            source_file, source_line
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,
                                  ?,?,?,
                                  ?,?,
                                  ?,?,
                                  ?,?,
                                  ?,?,?,
                                  ?,?,?)
                    """, (
                        rec.get("trace_id"),
                        rec.get("started_at"),
                        rec.get("ended_at"),
                        safe_int(rec.get("duration_ms")),
                        rec.get("method"),
                        rec.get("path"),
                        rec.get("query"),
                        safe_int(rec.get("status")),
                        rec.get("error"),
                        rec.get("model"),
                        stream_int,
                        rec.get("auth_hash"),
                        rec.get("client_ip"),
                        rec.get("user_agent"),
                        safe_int(rec.get("request_bytes")),
                        safe_int(rec.get("response_bytes")),
                        rec.get("request_content_type"),
                        rec.get("response_content_type"),
                        json.dumps(req_body, ensure_ascii=False) if req_body is not None else None,
                        json.dumps(resp_body, ensure_ascii=False) if resp_body is not None else None,
                        json.dumps(usage, ensure_ascii=False) if usage else None,
                        json.dumps(provider_meta, ensure_ascii=False) if provider_meta else None,
                        json.dumps(extra, ensure_ascii=False) if extra else None,
                        session_id,
                        str(fpath),
                        lineno,
                    ))
                    total_rows += 1

                    if total_rows % 5000 == 0 and progress_callback:
                        progress_callback(total_rows)

            conn.commit()
            print(f"  Imported from {fpath.name}", file=sys.stderr)
        except PermissionError:
            print(f"  SKIP (permission): {fpath.name}", file=sys.stderr)
            print(f"    -> docker compose run --rm trace-llm-proxy chmod 644 /app/traces/{fpath.name}", file=sys.stderr)

    conn.commit()
    conn.close()

    if progress_callback:
        progress_callback(total_rows)
    print(f"\nTotal: {total_rows} records imported", file=sys.stderr)
    return total_rows


# --------------- query helpers ---------------

def query_traces(db_path, params):
    """
    params: {
        model, model_re, path, path_re,
        status_min, status_max, status_error,
        min_duration, max_duration,
        since, until,
        error, no_error,
        auth_hash, client_ip,
        min_input_tokens, max_input_tokens,
        min_output_tokens, max_output_tokens,
        stream, no_stream,
        request_body_match, response_body_match,
        sort_by, sort_desc,
        limit, offset,
    }
    """
    conditions = []
    bindings = []

    if params.get("model"):
        conditions.append("model = ?")
        bindings.append(params["model"])
    if params.get("model_re"):
        conditions.append("model REGEXP ?")
        bindings.append(params["model_re"])

    if params.get("path"):
        conditions.append("path = ?")
        bindings.append(params["path"])
    if params.get("path_re"):
        conditions.append("path REGEXP ?")
        bindings.append(params["path_re"])

    if params.get("status_error"):
        conditions.append("status >= 400")
    else:
        if params.get("status_min") is not None:
            conditions.append("status >= ?")
            bindings.append(params["status_min"])
        if params.get("status_max") is not None:
            conditions.append("status <= ?")
            bindings.append(params["status_max"])

    if params.get("min_duration") is not None:
        conditions.append("duration_ms >= ?")
        bindings.append(params["min_duration"])
    if params.get("max_duration") is not None:
        conditions.append("duration_ms <= ?")
        bindings.append(params["max_duration"])

    if params.get("since"):
        conditions.append("started_at >= ?")
        bindings.append(params["since"])
    if params.get("until"):
        conditions.append("started_at < ?")
        bindings.append(params["until"])

    if params.get("error") and not params.get("no_error"):
        conditions.append("(error IS NOT NULL AND error != '')")
    if params.get("no_error") and not params.get("error"):
        conditions.append("(error IS NULL OR error = '')")

    if params.get("auth_hash"):
        conditions.append("auth_hash = ?")
        bindings.append(params["auth_hash"])
    if params.get("client_ip"):
        conditions.append("client_ip = ?")
        bindings.append(params["client_ip"])

    if params.get("stream") is not None:
        if params["stream"]:
            conditions.append("stream = 1")
        else:
            conditions.append("(stream = 0 OR stream IS NULL)")

    if params.get("request_body_match"):
        conditions.append("request_body REGEXP ?")
        bindings.append(params["request_body_match"])
    if params.get("response_body_match"):
        conditions.append("response_body REGEXP ?")
        bindings.append(params["response_body_match"])

    if params.get("session_id"):
        conditions.append("session_id = ?")
        bindings.append(params["session_id"])
    # Token count filtering requires parsing usage_json
    # We use JSON extraction in SQLite (stored as TEXT, we can use LIKE or json_extract)
    if params.get("min_input_tokens") is not None:
        conditions.append("json_extract(usage_json, '$.prompt_tokens') >= ?")
        bindings.append(params["min_input_tokens"])
    if params.get("max_input_tokens") is not None:
        conditions.append("json_extract(usage_json, '$.prompt_tokens') <= ?")
        bindings.append(params["max_input_tokens"])
    if params.get("min_output_tokens") is not None:
        conditions.append("json_extract(usage_json, '$.completion_tokens') >= ?")
        bindings.append(params["min_output_tokens"])
    if params.get("max_output_tokens") is not None:
        conditions.append("json_extract(usage_json, '$.completion_tokens') <= ?")
        bindings.append(params["max_output_tokens"])

    where = "WHERE " + " AND ".join(conditions) if conditions else ""

    # Sorting
    sort_field = params.get("sort_by", "started_at")
    sort_desc = params.get("sort_desc", True)
    allowed_fields = {"started_at", "duration_ms", "status", "model", "path",
                      "request_bytes", "response_bytes", "trace_id", "session_id"}
    if sort_field not in allowed_fields:
        sort_field = "started_at"
    order = "DESC" if sort_desc else "ASC"

    limit = params.get("limit", 100)
    offset = params.get("offset", 0)

    count_sql = f"SELECT COUNT(*) FROM traces {where}"
    data_sql = f"SELECT * FROM traces {where} ORDER BY {sort_field} {order} LIMIT ? OFFSET ?"

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        total = conn.execute(count_sql, bindings).fetchone()[0]
        rows = conn.execute(data_sql, bindings + [limit, offset]).fetchall()
        return total, [dict(r) for r in rows]
    finally:
        conn.close()


def query_summary(db_path):
    conn = sqlite3.connect(db_path)
    try:
        total = conn.execute("SELECT COUNT(*) FROM traces").fetchone()[0]
        errors = conn.execute("SELECT COUNT(*) FROM traces WHERE status >= 400 OR (error IS NOT NULL AND error != '')").fetchone()[0]
        models = conn.execute("SELECT model, COUNT(*) as cnt FROM traces WHERE model IS NOT NULL AND model != '' GROUP BY model ORDER BY cnt DESC LIMIT 20").fetchall()
        paths = conn.execute("SELECT path, COUNT(*) as cnt FROM traces WHERE path IS NOT NULL AND path != '' GROUP BY path ORDER BY cnt DESC LIMIT 15").fetchall()
        statuses = conn.execute("SELECT status, COUNT(*) as cnt FROM traces GROUP BY status ORDER BY cnt DESC").fetchall()

        dur_stats = conn.execute("""
            SELECT MIN(duration_ms), AVG(duration_ms), MAX(duration_ms)
            FROM traces WHERE duration_ms IS NOT NULL
        """).fetchone()
        # P50 and P95
        dur_count = conn.execute("SELECT COUNT(*) FROM traces WHERE duration_ms IS NOT NULL").fetchone()[0]
        p50 = None
        p95 = None
        if dur_count and dur_count > 0:
            mid = dur_count // 2
            p95i = int(dur_count * 0.95)
            row = conn.execute("SELECT duration_ms FROM traces WHERE duration_ms IS NOT NULL ORDER BY duration_ms LIMIT 1 OFFSET ?", (mid,)).fetchone()
            if row:
                p50 = row[0]
            row = conn.execute("SELECT duration_ms FROM traces WHERE duration_ms IS NOT NULL ORDER BY duration_ms LIMIT 1 OFFSET ?", (min(p95i, dur_count-1),)).fetchone()
            if row:
                p95 = row[0]

        # Token stats
        tok_count = conn.execute("SELECT COUNT(*) FROM traces WHERE usage_json IS NOT NULL AND usage_json != ''").fetchone()[0]
        tok_data = {}
        if tok_count > 0:
            row = conn.execute("SELECT AVG(json_extract(usage_json, '$.prompt_tokens')), AVG(json_extract(usage_json, '$.completion_tokens')) FROM traces WHERE json_extract(usage_json, '$.prompt_tokens') IS NOT NULL").fetchone()
            if row:
                tok_data["avg_prompt"] = round(row[0]) if row[0] else 0
                tok_data["avg_completion"] = round(row[1]) if row[1] else 0
            row = conn.execute("SELECT SUM(json_extract(usage_json, '$.prompt_tokens')), SUM(json_extract(usage_json, '$.completion_tokens')) FROM traces WHERE json_extract(usage_json, '$.prompt_tokens') IS NOT NULL").fetchone()
            if row:
                tok_data["total_prompt"] = row[0] or 0
                tok_data["total_completion"] = row[1] or 0

        # Date range
        date_range = conn.execute("SELECT MIN(started_at), MAX(started_at) FROM traces").fetchone()

        hourly = conn.execute("""
            SELECT SUBSTR(started_at, 1, 13) as hour, COUNT(*) as cnt
            FROM traces WHERE started_at IS NOT NULL
            GROUP BY hour ORDER BY hour
        """).fetchall()

        return {
            "total": total,
            "errors": errors,
            "error_rate": round(errors / max(total, 1) * 100, 1),
            "models": [{"model": r[0] or "(empty)", "count": r[1]} for r in models],
            "paths": [{"path": r[0] or "(empty)", "count": r[1]} for r in paths],
            "statuses": {str(r[0]): r[1] for r in statuses},
            "duration": {
                "min": round(dur_stats[0]) if dur_stats and dur_stats[0] else 0,
                "avg": round(dur_stats[1]) if dur_stats and dur_stats[1] else 0,
                "max": round(dur_stats[2]) if dur_stats and dur_stats[2] else 0,
                "p50": p50,
                "p95": p95,
            },
            "tokens": tok_data,
            "date_range": {
                "from": date_range[0] if date_range else None,
                "to": date_range[1] if date_range else None,
            },
            "hourly": [{"hour": r[0], "count": r[1]} for r in hourly],
        }
    finally:
        conn.close()


def query_unique_values(db_path, field):
    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute(f"SELECT DISTINCT {field} FROM traces WHERE {field} IS NOT NULL AND {field} != '' ORDER BY {field}").fetchall()
        return [r[0] for r in rows]
    finally:
        conn.close()


def query_group_stats(db_path, group_by, stat_on="duration_ms", top=0):
    allowed_group = {"model", "path", "status", "auth_hash", "method"}
    allowed_stat = {"duration_ms", "request_bytes", "response_bytes"}
    if group_by not in allowed_group:
        return []
    if stat_on not in allowed_stat:
        stat_on = "duration_ms"

    sql = f"""
        SELECT {group_by},
               COUNT(*) as count,
               MIN({stat_on}) as min_val,
               AVG({stat_on}) as avg_val,
               MAX({stat_on}) as max_val,
               SUM({stat_on}) as sum_val
        FROM traces
        WHERE {group_by} IS NOT NULL AND {group_by} != ''
          AND {stat_on} IS NOT NULL
        GROUP BY {group_by}
        ORDER BY count DESC
    """
    if top > 0:
        sql += f" LIMIT {top}"

    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute(sql).fetchall()
        return [dict(zip(["key", "count", "min", "avg", "max", "sum"], r)) for r in rows]
    finally:
        conn.close()


# --------------- Flask app ---------------

app = flask.Flask(__name__)

# Will be set from outside
DB_PATH = None
TRACE_DIR = None
DEV_MODE = False  # If true, serve sample data when real files aren't available


def get_db_path():
    return DB_PATH


def get_trace_dir():
    return TRACE_DIR


def build_url_param(params_dict):
    """Convert dict to URL query string, skipping None values."""
    return "&".join(f"{k}={v}" for k, v in params_dict.items() if v is not None)


# ---- API routes ----

@app.route("/api/traces")
def api_traces():
    db = get_db_path()
    if not db or not os.path.exists(db):
        return {"error": "Database not found. Import data first."}, 400

    params = {
        "model": flask.request.args.get("model"),
        "model_re": flask.request.args.get("model_re"),
        "path": flask.request.args.get("path"),
        "path_re": flask.request.args.get("path_re"),
        "status_error": flask.request.args.get("status_error", "").lower() == "true",
        "status_min": flask.request.args.get("status_min", type=int),
        "status_max": flask.request.args.get("status_max", type=int),
        "min_duration": flask.request.args.get("min_duration", type=int),
        "max_duration": flask.request.args.get("max_duration", type=int),
        "since": flask.request.args.get("since"),
        "until": flask.request.args.get("until"),
        "error": flask.request.args.get("error", "").lower() == "true",
        "no_error": flask.request.args.get("no_error", "").lower() == "true",
        "auth_hash": flask.request.args.get("auth_hash"),
        "client_ip": flask.request.args.get("client_ip"),
        "min_input_tokens": flask.request.args.get("min_input_tokens", type=int),
        "max_input_tokens": flask.request.args.get("max_input_tokens", type=int),
        "min_output_tokens": flask.request.args.get("min_output_tokens", type=int),
        "max_output_tokens": flask.request.args.get("max_output_tokens", type=int),
        "stream": flask.request.args.get("stream"),
        "request_body_match": flask.request.args.get("request_body_match"),
        "response_body_match": flask.request.args.get("response_body_match"),
        "session_id": flask.request.args.get("session_id"),
        "sort_by": flask.request.args.get("sort_by", "started_at"),
        "sort_desc": flask.request.args.get("sort_desc", "true").lower() != "false",
        "limit": flask.request.args.get("limit", 100, type=int),
        "offset": flask.request.args.get("offset", 0, type=int),
    }

    # Parse stream param properly
    stream_val = flask.request.args.get("stream")
    if stream_val is not None:
        if stream_val.lower() == "true":
            params["stream"] = True
        elif stream_val.lower() == "false":
            params["stream"] = False
        else:
            params["stream"] = None

    total, rows = query_traces(db, params)
    return {
        "total": total,
        "limit": params["limit"],
        "offset": params["offset"],
        "rows": rows,
    }


@app.route("/api/traces/<int:row_id>")
def api_trace_detail(row_id):
    db = get_db_path()
    if not db or not os.path.exists(db):
        return {"error": "Database not found"}, 400

    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT * FROM traces WHERE row_id = ?", (row_id,)).fetchone()
        if not row:
            return {"error": "Not found"}, 404
        data = dict(row)
        # Parse JSON fields
        for f in ("request_body", "response_body"):
            if data.get(f):
                try:
                    data[f] = json.loads(data[f])
                except (json.JSONDecodeError, TypeError):
                    pass
        return data
    finally:
        conn.close()


@app.route("/api/summary")
def api_summary():
    db = get_db_path()
    if not db or not os.path.exists(db):
        return {"error": "Database not found"}, 400
    return query_summary(db)


@app.route("/api/models")
def api_models():
    db = get_db_path()
    if not db or not os.path.exists(db):
        return {"error": "Database not found"}, 400
    return {"models": query_unique_values(db, "model")}


@app.route("/api/paths")
def api_paths():
    db = get_db_path()
    if not db or not os.path.exists(db):
        return {"error": "Database not found"}, 400
    return {"paths": query_unique_values(db, "path")}



@app.route("/api/session_ids")
def api_session_ids():
    db = get_db_path()
    if not db or not os.path.exists(db):
        return {"error": "Database not found"}, 400
    return {"session_ids": query_unique_values(db, "session_id")}

@app.route("/api/stats")
def api_stats():
    db = get_db_path()
    if not db or not os.path.exists(db):
        return {"error": "Database not found"}, 400
    group_by = flask.request.args.get("group_by", "model")
    stat_on = flask.request.args.get("stat_on", "duration_ms")
    top = flask.request.args.get("top", 0, type=int)
    return {"rows": query_group_stats(db, group_by, stat_on, top)}


@app.route("/")
def index():
    return flask.render_template_string(HTML_TEMPLATE)


# --------------- HTML template ---------------

HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Trace Viewer</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", Roboto, sans-serif; font-size: 13px; line-height: 1.5; color: #1a1a2e; background: #f4f5f7; }
  a { color: #2563eb; text-decoration: none; }
  a:hover { text-decoration: underline; }

  /* Layout */
  .app { display: flex; flex-direction: column; height: 100vh; }
  .topbar { background: #1a1a2e; color: #e0e0e0; padding: 0 24px; height: 48px; display: flex; align-items: center; justify-content: space-between; flex-shrink: 0; }
  .topbar h1 { font-size: 16px; font-weight: 600; color: #fff; }
  .topbar .nav { display: flex; gap: 16px; }
  .topbar .nav a { color: #94a3b8; font-size: 13px; padding: 4px 8px; border-radius: 4px; cursor: pointer; }
  .topbar .nav a:hover, .topbar .nav a.active { color: #fff; background: rgba(255,255,255,0.1); text-decoration: none; }
  .topbar .status { font-size: 11px; color: #64748b; }

  .main { flex: 1; display: flex; overflow: hidden; }

  /* Sidebar filters */
  .sidebar { width: 280px; background: #fff; border-right: 1px solid #e2e8f0; overflow-y: auto; flex-shrink: 0; padding: 16px; }
  .sidebar h3 { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px; color: #64748b; margin: 16px 0 8px; }
  .sidebar h3:first-child { margin-top: 0; }
  .sidebar label { display: block; font-size: 12px; color: #475569; margin-bottom: 2px; }
  .sidebar input, .sidebar select { width: 100%; padding: 6px 8px; border: 1px solid #cbd5e1; border-radius: 4px; font-size: 12px; margin-bottom: 8px; background: #fff; color: #1a1a2e; }
  .sidebar input:focus, .sidebar select:focus { outline: none; border-color: #2563eb; box-shadow: 0 0 0 2px rgba(37,99,235,0.15); }
  .sidebar .row { display: flex; gap: 8px; }
  .sidebar .row > * { flex: 1; }
  .sidebar .checkbox-row { display: flex; align-items: center; gap: 6px; margin-bottom: 8px; }
  .sidebar .checkbox-row input[type="checkbox"] { width: auto; margin-bottom: 0; }
  .sidebar .checkbox-row label { margin-bottom: 0; cursor: pointer; }
  .btn { padding: 6px 16px; border: none; border-radius: 4px; font-size: 12px; font-weight: 500; cursor: pointer; }
  .btn-primary { background: #2563eb; color: #fff; }
  .btn-primary:hover { background: #1d4ed8; }
  .btn-secondary { background: #e2e8f0; color: #475569; }
  .btn-secondary:hover { background: #cbd5e1; }
  .btn-row { display: flex; gap: 8px; margin-top: 4px; }

  /* Content area */
  .content { flex: 1; display: flex; flex-direction: column; overflow: hidden; }
  .toolbar { padding: 8px 16px; background: #fff; border-bottom: 1px solid #e2e8f0; display: flex; align-items: center; justify-content: space-between; flex-shrink: 0; font-size: 12px; color: #64748b; }
  .toolbar .pagination { display: flex; align-items: center; gap: 8px; }
  .toolbar .pagination button { background: #e2e8f0; border: none; border-radius: 4px; padding: 4px 10px; font-size: 12px; cursor: pointer; color: #475569; }
  .toolbar .pagination button:hover { background: #cbd5e1; }
  .toolbar .pagination button:disabled { opacity: 0.4; cursor: default; }

  /* Table */
  .table-wrap { flex: 1; overflow: auto; }
  table { width: 100%; border-collapse: collapse; font-size: 12px; }
  thead { position: sticky; top: 0; z-index: 1; }
  th { background: #f8fafc; border-bottom: 2px solid #e2e8f0; padding: 8px 10px; text-align: left; font-weight: 600; color: #475569; white-space: nowrap; cursor: pointer; user-select: none; }
  th:hover { color: #1a1a2e; }
  th .sort-icon { opacity: 0.3; margin-left: 4px; }
  th.sorted .sort-icon { opacity: 1; color: #2563eb; }
  td { padding: 7px 10px; border-bottom: 1px solid #f1f5f9; vertical-align: top; white-space: nowrap; }
  tr:hover td { background: #f8fafc; }
  tr.error td { background: #fef2f2; }
  tr.error:hover td { background: #fee2e2; }
  td.status { font-weight: 600; }
  td.status.ok { color: #059669; }
  td.status.warn { color: #d97706; }
  td.status.err { color: #dc2626; }
  td.model { max-width: 200px; overflow: hidden; text-overflow: ellipsis; }
  td.path { max-width: 250px; overflow: hidden; text-overflow: ellipsis; }
  td.duration { text-align: right; font-variant-numeric: tabular-nums; }
  td.bytes { text-align: right; font-variant-numeric: tabular-nums; color: #64748b; }

  /* Detail panel */
  .detail-panel { background: #fff; border-top: 1px solid #e2e8f0; max-height: 40vh; overflow-y: auto; display: none; flex-shrink: 0; }
  .detail-panel.open { display: block; }
  .detail-panel .detail-header { padding: 10px 16px; border-bottom: 1px solid #e2e8f0; display: flex; align-items: center; justify-content: space-between; }
  .detail-panel .detail-header h3 { font-size: 13px; font-weight: 600; }
  .detail-panel .detail-header .close-btn { background: none; border: none; font-size: 18px; cursor: pointer; color: #94a3b8; }
  .detail-panel .detail-body { padding: 12px 16px; }
  .detail-panel pre { background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 4px; padding: 10px; font-size: 11px; font-family: "SF Mono", "Fira Code", monospace; overflow-x: auto; max-height: 200px; overflow-y: auto; white-space: pre-wrap; word-break: break-all; }
  .detail-panel .field-table td { white-space: normal; }
  .detail-panel .field-table td:first-child { font-weight: 600; color: #475569; width: 140px; }

  /* Summary page */
  #summary-view { display: none; padding: 20px; overflow-y: auto; }
  #summary-view.active { display: block; }
  #trace-view { display: flex; flex-direction: column; flex: 1; overflow: hidden; }
  .summary-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(200px, 1fr)); gap: 12px; margin-bottom: 20px; }
  .summary-card { background: #fff; border: 1px solid #e2e8f0; border-radius: 6px; padding: 14px; }
  .summary-card .label { font-size: 11px; color: #64748b; text-transform: uppercase; letter-spacing: 0.5px; margin-bottom: 4px; }
  .summary-card .value { font-size: 22px; font-weight: 700; color: #1a1a2e; }
  .summary-card .sub { font-size: 11px; color: #94a3b8; margin-top: 2px; }
  .summary-card.warn .value { color: #dc2626; }
  .summary-section { background: #fff; border: 1px solid #e2e8f0; border-radius: 6px; padding: 14px; margin-bottom: 12px; }
  .summary-section h3 { font-size: 13px; font-weight: 600; margin-bottom: 10px; }
  .bar-chart { margin-top: 4px; }
  .bar-row { display: flex; align-items: center; margin-bottom: 3px; font-size: 12px; }
  .bar-label { width: 140px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; flex-shrink: 0; }
  .bar-track { flex: 1; height: 16px; background: #f1f5f9; border-radius: 3px; position: relative; overflow: hidden; margin: 0 8px; }
  .bar-fill { height: 100%; background: #2563eb; border-radius: 3px; min-width: 2px; }
  .bar-value { width: 60px; text-align: right; font-variant-numeric: tabular-nums; color: #64748b; flex-shrink: 0; }
  .hourly-chart { display: flex; align-items: flex-end; gap: 2px; height: 80px; margin-top: 10px; }
  .hourly-bar { flex: 1; background: #2563eb; border-radius: 2px 2px 0 0; min-height: 1px; position: relative; }
  .hourly-bar:hover { background: #1d4ed8; }
  .hourly-bar .tooltip { display: none; position: absolute; bottom: 100%; left: 50%; transform: translateX(-50%); background: #1a1a2e; color: #fff; padding: 2px 6px; border-radius: 3px; font-size: 10px; white-space: nowrap; z-index: 10; }
  .hourly-bar:hover .tooltip { display: block; }
  .hourly-labels { display: flex; font-size: 9px; color: #94a3b8; margin-top: 2px; }
  .hourly-labels span { flex: 1; text-align: center; }

  /* Empty state */
  .empty-state { padding: 40px; text-align: center; color: #94a3b8; }
  .empty-state h2 { font-size: 16px; margin-bottom: 8px; color: #64748b; }

  /* Loading */
  .loading { display: none; text-align: center; padding: 40px; color: #94a3b8; }
  .spinner { display: inline-block; width: 24px; height: 24px; border: 3px solid #e2e8f0; border-top-color: #2563eb; border-radius: 50%; animation: spin 0.8s linear infinite; margin-bottom: 8px; }
  @keyframes spin { to { transform: rotate(360deg); } }

  /* Responsive */
  @media (max-width: 900px) {
    .sidebar { width: 240px; }
    .bar-label { width: 100px; }
  }
  @media (max-width: 640px) {
    .main { flex-direction: column; }
    .sidebar { width: 100%; max-height: 200px; border-right: none; border-bottom: 1px solid #e2e8f0; }
    .summary-grid { grid-template-columns: 1fr 1fr; }
  }
</style>
</head>
<body>
<div class="app">
  <div class="topbar">
    <h1>Trace Viewer</h1>
    <div class="nav">
      <a class="active" onclick="showView('traces')">Traces</a>
      <a onclick="showView('summary')">Summary</a>
    </div>
    <div class="status" id="db-status"></div>
  </div>

  <div class="main">
    <!-- Filters sidebar -->
    <div class="sidebar" id="filter-sidebar">
      <h3>Filters</h3>

      <label>Model</label>
      <select id="f-model" onchange="applyFilters()">
        <option value="">All</option>
      </select>

      <label>Path</label>
      <select id="f-path" onchange="applyFilters()">
        <option value="">All</option>
      </select>

      <label>Status</label>
      <div class="row">
        <input type="number" id="f-status-min" placeholder="Min" onchange="applyFilters()">
        <input type="number" id="f-status-max" placeholder="Max" onchange="applyFilters()">
      </div>
      <div class="checkbox-row">
        <input type="checkbox" id="f-status-error" onchange="applyFilters()">
        <label for="f-status-error">Only errors (>=400)</label>
      </div>

      <label>Duration (ms)</label>
      <div class="row">
        <input type="number" id="f-dur-min" placeholder="Min" onchange="applyFilters()">
        <input type="number" id="f-dur-max" placeholder="Max" onchange="applyFilters()">
      </div>

      <h3>Time Range</h3>
      <label>Since</label>
      <input type="text" id="f-since" placeholder="2026-06-27" onchange="applyFilters()">
      <label>Until</label>
      <input type="text" id="f-until" placeholder="2026-06-28" onchange="applyFilters()">

      <h3>Options</h3>
      <div class="checkbox-row">
        <input type="checkbox" id="f-error" onchange="applyFilters()">
        <label for="f-error">Has error</label>
      </div>
      <div class="checkbox-row">
        <input type="checkbox" id="f-no-error" onchange="applyFilters()">
        <label for="f-no-error">No error</label>
      </div>
      <div class="checkbox-row">
        <input type="checkbox" id="f-stream" onchange="applyFilters()">
        <label for="f-stream">Stream</label>
      </div>
      <label>Session ID</label>
      <select id="f-session-id" onchange="applyFilters()">
        <option value="">All</option>
      </select>

      <label>Body text search</label>
      <input type="text" id="f-resp-match" placeholder="Response regex" onchange="applyFilters()">

      <label>Min output tokens</label>
      <input type="number" id="f-min-out-tok" placeholder="e.g. 500" onchange="applyFilters()">

      <div class="btn-row">
        <button class="btn btn-primary" onclick="applyFilters()">Apply</button>
        <button class="btn btn-secondary" onclick="resetFilters()">Reset</button>
      </div>
    </div>

    <!-- Content -->
    <div class="content" id="trace-view">
      <div class="toolbar">
        <span id="result-info">Loading...</span>
        <div class="pagination">
          <button id="btn-prev" onclick="goPage(-1)" disabled>Prev</button>
          <span id="page-info"></span>
          <button id="btn-next" onclick="goPage(1)" disabled>Next</button>
        </div>
      </div>
      <div class="loading" id="loading-indicator">
        <div class="spinner"></div>
        <div>Loading traces...</div>
      </div>
      <div class="table-wrap" id="table-wrap" style="display:none">
        <table>
          <thead>
            <tr>
              <th onclick="sortBy('started_at')" class="sorted">Time <span class="sort-icon">▼</span></th>
              <th onclick="sortBy('model')">Model</th>
              <th onclick="sortBy('path')">Path</th>
              <th onclick="sortBy('session_id')">Session</th>
              <th onclick="sortBy('status')">Status</th>
              <th onclick="sortBy('duration_ms')">Duration</th>
              <th>Tokens</th>
              <th>Error</th>
            </tr>
          </thead>
          <tbody id="trace-table-body"></tbody>
        </table>
      </div>
      <div class="detail-panel" id="detail-panel">
        <div class="detail-header">
          <h3 id="detail-title">Detail</h3>
          <button class="close-btn" onclick="closeDetail()">&times;</button>
        </div>
        <div class="detail-body" id="detail-body"></div>
      </div>
    </div>

    <!-- Summary view -->
    <div id="summary-view">
      <div class="loading" id="summary-loading">
        <div class="spinner"></div>
        <div>Loading summary...</div>
      </div>
      <div id="summary-content" style="display:none"></div>
    </div>
  </div>
</div>

<script>
let state = {
  page: 0,
  limit: 100,
  sortBy: 'started_at',
  sortDesc: true,
  total: 0,
  filters: {},
};

function showView(name) {
  document.querySelectorAll('.nav a').forEach(a => a.classList.remove('active'));
  document.getElementById('trace-view').style.display = name === 'traces' ? 'flex' : 'none';
  document.getElementById('summary-view').classList.toggle('active', name === 'summary');
  document.querySelector(`.nav a[onclick="showView('${name}')"]`).classList.add('active');
  if (name === 'summary') loadSummary();
}

function getFilters() {
  const f = {
    model: document.getElementById('f-model').value || undefined,
    path: document.getElementById('f-path').value || undefined,
    status_min: parseInt(document.getElementById('f-status-min').value) || undefined,
    status_max: parseInt(document.getElementById('f-status-max').value) || undefined,
    status_error: document.getElementById('f-status-error').checked || undefined,
    min_duration: parseInt(document.getElementById('f-dur-min').value) || undefined,
    max_duration: parseInt(document.getElementById('f-dur-max').value) || undefined,
    since: document.getElementById('f-since').value || undefined,
    until: document.getElementById('f-until').value || undefined,
    error: document.getElementById('f-error').checked || undefined,
    no_error: document.getElementById('f-no-error').checked || undefined,
    stream: document.getElementById('f-stream').checked || undefined,
    response_body_match: document.getElementById('f-resp-match').value || undefined,
    session_id: document.getElementById('f-session-id').value || undefined,
    min_output_tokens: parseInt(document.getElementById('f-min-out-tok').value) || undefined,
  };
  // Clean up undefined values
  Object.keys(f).forEach(k => { if (f[k] === undefined || f[k] === false) delete f[k]; });
  return f;
}

function applyFilters() {
  state.page = 0;
  state.filters = getFilters();
  loadTraces();
}

function resetFilters() {
  document.querySelectorAll('.sidebar select').forEach(el => el.value = '');
  document.querySelectorAll('.sidebar input').forEach(el => el.value = '');
  document.querySelectorAll('.sidebar input[type="checkbox"]').forEach(el => el.checked = false);
  state.page = 0;
  state.filters = {};
  loadTraces();
}

function sortBy(field) {
  if (state.sortBy === field) {
    state.sortDesc = !state.sortDesc;
  } else {
    state.sortBy = field;
    state.sortDesc = true;
  }
  document.querySelectorAll('th').forEach(th => th.classList.remove('sorted'));
  const th = document.querySelector(`th[onclick="sortBy('${field}')"]`);
  if (th) th.classList.add('sorted');
  loadTraces();
}

function goPage(delta) {
  state.page = Math.max(0, state.page + delta);
  loadTraces();
}

async function loadTraces() {
  const params = new URLSearchParams();
  params.set('limit', state.limit);
  params.set('offset', state.page * state.limit);
  params.set('sort_by', state.sortBy);
  params.set('sort_desc', state.sortDesc);

  // Apply active filters
  const filters = state.filters;
  Object.keys(filters).forEach(k => {
    if (filters[k] !== undefined && filters[k] !== null) {
      params.set(k, filters[k]);
    }
  });

  // Try to get filters from sidebar if state.filters is empty
  if (Object.keys(filters).length === 0) {
    const sidebarFilters = getFilters();
    Object.keys(sidebarFilters).forEach(k => params.set(k, sidebarFilters[k]));
  }

  document.getElementById('loading-indicator').style.display = 'block';
  document.getElementById('table-wrap').style.display = 'none';

  try {
    const resp = await fetch('/api/traces?' + params.toString());
    const data = await resp.json();
    if (data.error) { document.getElementById('result-info').textContent = 'Error: ' + data.error; return; }

    state.total = data.total;
    renderTable(data.rows, data.total);
  } catch (e) {
    document.getElementById('result-info').textContent = 'Error: ' + e.message;
  } finally {
    document.getElementById('loading-indicator').style.display = 'none';
  }
}

function renderTable(rows, total) {
  const tbody = document.getElementById('trace-table-body');
  if (!rows || rows.length === 0) {
    tbody.innerHTML = '<tr><td colspan="8"><div class="empty-state"><h2>No matching traces</h2><p>Try adjusting filters</p></div></td></tr>';
    document.getElementById('result-info').textContent = '0 results';
    document.getElementById('table-wrap').style.display = 'block';
    document.getElementById('btn-prev').disabled = true;
    document.getElementById('btn-next').disabled = true;
    return;
  }

  let html = '';
  for (const r of rows) {
    const isError = r.status >= 400 || r.error;
    const statusClass = r.status >= 400 ? 'err' : r.status >= 300 ? 'warn' : 'ok';
    const dur = r.duration_ms != null ? (r.duration_ms >= 1000 ? (r.duration_ms/1000).toFixed(1) + 's' : r.duration_ms + 'ms') : '-';

    let tokens = '';
    if (r.usage_json) {
      try {
        const u = JSON.parse(r.usage_json);
        const inp = u.prompt_tokens || u.input_tokens || '-';
        const out = u.completion_tokens || u.output_tokens || '-';
        tokens = inp + ' → ' + out;
      } catch(e) { tokens = ''; }
    }

    const errMsg = r.error ? (r.error.length > 50 ? r.error.substring(0, 50) + '...' : r.error) : '';

    html += `<tr class="${isError ? 'error' : ''}" onclick="showDetail(${r.row_id})">
      <td style="font-size:11px;color:#64748b">${r.started_at ? r.started_at.substring(0, 19).replace('T', ' ') : '-'}</td>
      <td class="model" title="${r.model || ''}">${r.model || '-'}</td>
      <td class="path" title="${r.path || ''}">${r.path || '-'}</td>
      <td style="font-size:11px;color:#64748b" title="${r.session_id || }">${r.session_id ? r.session_id.substring(0, 16) + (r.session_id.length > 16 ? ... : ) : -}</td>
      <td class="status ${statusClass}">${r.status}</td>
      <td class="duration">${dur}</td>
      <td style="font-size:11px;color:#64748b">${tokens}</td>
      <td style="color:#dc2626;font-size:11px;max-width:200px;overflow:hidden;text-overflow:ellipsis">${errMsg}</td>
    </tr>`;
  }
  tbody.innerHTML = html;
  document.getElementById('table-wrap').style.display = 'block';

  // Pagination
  const pages = Math.ceil(total / state.limit);
  document.getElementById('result-info').textContent = `${total} results (page ${state.page+1}/${pages})`;
  document.getElementById('btn-prev').disabled = state.page <= 0;
  document.getElementById('btn-next').disabled = state.page >= pages - 1;
}

async function showDetail(rowId) {
  const panel = document.getElementById('detail-panel');
  const body = document.getElementById('detail-body');
  panel.classList.add('open');
  body.innerHTML = '<div class="loading" style="display:block"><div class="spinner"></div></div>';
  document.getElementById('detail-title').textContent = `Trace #${rowId}`;

  try {
    const resp = await fetch(`/api/traces/${rowId}`);
    const r = await resp.json();
    if (r.error) { body.innerHTML = r.error; return; }

    let reqBodyHtml = '',
        respBodyHtml = '',
        fieldRows = '';

    const fields = [
      ['Trace ID', r.trace_id],
      ['Started', r.started_at],
      ['Ended', r.ended_at],
      ['Duration', r.duration_ms != null ? r.duration_ms + 'ms' : '-'],
      ['Method', r.method],
      ['Path', r.path],
      ['Query', r.query],
      ['Status', r.status],
      ['Model', r.model],
      ['Stream', r.stream === 1 ? 'Yes' : r.stream === 0 ? 'No' : '-'],
      ['Session ID', r.session_id],
      ['Auth Hash', r.auth_hash],
      ['Client IP', r.client_ip],
      ['Request Bytes', r.request_bytes],
      ['Response Bytes', r.response_bytes],
      ['Error', r.error],
    ];
    for (const [k, v] of fields) {
      if (v != null && v !== '') {
        fieldRows += `<tr><td>${k}</td><td>${typeof v === 'string' ? v : JSON.stringify(v)}</td></tr>`;
      }
    }

    if (r.request_body) {
      const text = typeof r.request_body === 'string' ? r.request_body : JSON.stringify(r.request_body, null, 2);
      reqBodyHtml = `<h4 style="margin:8px 0 4px">Request Body</h4><pre>${escapeHtml(text)}</pre>`;
    }
    if (r.response_body) {
      const text = typeof r.response_body === 'string' ? r.response_body : JSON.stringify(r.response_body, null, 2);
      respBodyHtml = `<h4 style="margin:8px 0 4px">Response Body</h4><pre>${escapeHtml(text)}</pre>`;
    }

    body.innerHTML = `
      <table class="field-table"><tbody>${fieldRows}</tbody></table>
      ${reqBodyHtml}
      ${respBodyHtml}
    `;
  } catch (e) {
    body.innerHTML = 'Error: ' + e.message;
  }
}

function closeDetail() {
  document.getElementById('detail-panel').classList.remove('open');
}

function escapeHtml(str) {
  const div = document.createElement('div');
  div.textContent = str;
  return div.innerHTML;
}

async function loadSummary() {
  document.getElementById('summary-loading').style.display = 'block';
  document.getElementById('summary-content').style.display = 'none';

  try {
    const resp = await fetch('/api/summary');
    const s = await resp.json();
    if (s.error) { document.getElementById('summary-content').innerHTML = '<div class="empty-state"><h2>Error</h2><p>' + s.error + '</p></div>'; return; }

    renderSummary(s);
  } catch (e) {
    document.getElementById('summary-content').innerHTML = '<div class="empty-state"><h2>Error</h2><p>' + e.message + '</p></div>';
  } finally {
    document.getElementById('summary-loading').style.display = 'none';
    document.getElementById('summary-content').style.display = 'block';
  }
}

function renderSummary(s) {
  // Summary cards
  const maxModelCount = Math.max(...s.models.map(m => m.count), 1);
  const maxPathCount = Math.max(...s.paths.map(p => p.count), 1);
  const maxHourly = Math.max(...s.hourly.map(h => h.count), 1);

  let modelBars = s.models.map(m =>
    `<div class="bar-row"><span class="bar-label" title="${m.model}">${m.model}</span><div class="bar-track"><div class="bar-fill" style="width:${(m.count/maxModelCount*100).toFixed(1)}%"></div></div><span class="bar-value">${m.count.toLocaleString()}</span></div>`
  ).join('');

  let pathBars = s.paths.map(p =>
    `<div class="bar-row"><span class="bar-label" title="${p.path}">${p.path}</span><div class="bar-track"><div class="bar-fill" style="width:${(p.count/maxPathCount*100).toFixed(1)}%"></div></div><span class="bar-value">${p.count.toLocaleString()}</span></div>`
  ).join('');

  let statusBars = Object.entries(s.statuses).map(([code, cnt]) =>
    `<div class="bar-row"><span class="bar-label">${code}</span><div class="bar-track"><div class="bar-fill" style="width:${(cnt/Object.values(s.statuses).reduce((a,b)=>a+b,0)*100).toFixed(1)}%"></div></div><span class="bar-value">${cnt.toLocaleString()}</span></div>`
  ).join('');

  let hourlyBars = s.hourly.map(h => {
    const pct = (h.count / maxHourly * 100).toFixed(1);
    const date = h.hour.replace('T', ' ');
    return `<div class="hourly-bar" style="height:${pct}%"><div class="tooltip">${date}: ${h.count}</div></div>`;
  }).join('');

  let hourlyLabels = s.hourly.map((h, i) => {
    if (i % Math.ceil(s.hourly.length / 12) === 0) {
      return `<span>${h.hour.substring(5, 10)}</span>`;
    }
    return '';
  }).join('');

  let tokInfo = '';
  if (s.tokens && s.tokens.avg_prompt) {
    tokInfo = `<div class="summary-section">
      <h3>Token Usage</h3>
      <div class="bar-row"><span class="bar-label">Avg Input</span><span class="bar-value">${s.tokens.avg_prompt.toLocaleString()}</span></div>
      <div class="bar-row"><span class="bar-label">Avg Output</span><span class="bar-value">${s.tokens.avg_completion.toLocaleString()}</span></div>
      <div class="bar-row"><span class="bar-label">Total Input</span><span class="bar-value">${s.tokens.total_prompt.toLocaleString()}</span></div>
      <div class="bar-row"><span class="bar-label">Total Output</span><span class="bar-value">${s.tokens.total_completion.toLocaleString()}</span></div>
    </div>`;
  }

  document.getElementById('summary-content').innerHTML = `
    <div class="summary-grid">
      <div class="summary-card ${s.error_rate > 10 ? 'warn' : ''}">
        <div class="label">Total Requests</div>
        <div class="value">${s.total.toLocaleString()}</div>
        <div class="sub">Since ${s.date_range.from ? s.date_range.from.substring(0, 10) : '-'}</div>
      </div>
      <div class="summary-card ${s.error_rate > 10 ? 'warn' : ''}">
        <div class="label">Errors</div>
        <div class="value">${s.errors.toLocaleString()}</div>
        <div class="sub">${s.error_rate}% error rate</div>
      </div>
      <div class="summary-card">
        <div class="label">Models</div>
        <div class="value">${s.models.length}</div>
        <div class="sub">top: ${s.models[0] ? s.models[0].model : '-'}</div>
      </div>
      <div class="summary-card">
        <div class="label">Duration</div>
        <div class="value">${s.duration.avg}ms</div>
        <div class="sub">P50: ${s.duration.p50}ms / P95: ${s.duration.p95}ms</div>
      </div>
    </div>

    ${tokInfo}

    <div class="summary-section">
      <h3>Hourly Request Volume</h3>
      <div class="hourly-chart">${hourlyBars}</div>
      <div class="hourly-labels">${hourlyLabels}</div>
    </div>

    <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px">
      <div class="summary-section">
        <h3>Models</h3>
        <div class="bar-chart">${modelBars}</div>
      </div>
      <div class="summary-section">
        <h3>Paths</h3>
        <div class="bar-chart">${pathBars}</div>
      </div>
    </div>

    <div class="summary-section">
      <h3>Status Codes</h3>
      <div class="bar-chart">${statusBars}</div>
    </div>
  `;
}

// Init
async function init() {
  document.getElementById('db-status').textContent = 'Connecting...';
  try {
    // Load filter dropdowns
    const [modelsResp, pathsResp] = await Promise.all([
      fetch('/api/models'),
      fetch('/api/paths'),
    ]);
    const models = await modelsResp.json();
    const paths = await pathsResp.json();

    const modelSelect = document.getElementById('f-model');
    models.models.forEach(m => {
      const opt = document.createElement('option');
      opt.value = m; opt.textContent = m;
      modelSelect.appendChild(opt);
    });

    const pathSelect = document.getElementById('f-path');
    paths.paths.forEach(p => {
    
    // Load session_ids dropdown
    const sessionIdsResp = await fetch('/api/session_ids');
    const sessionIds = await sessionIdsResp.json();
    const sessionIdSelect = document.getElementById('f-session-id');
    sessionIds.session_ids.forEach(sid => {
      const opt = document.createElement('option');
      opt.value = sid; opt.textContent = sid.length > 30 ? sid.substring(0, 30) + '...' : sid;
      sessionIdSelect.appendChild(opt);
    });
      const opt = document.createElement('option');
      opt.value = p; opt.textContent = p;
      pathSelect.appendChild(opt);
    });

    document.getElementById('db-status').textContent = 'Ready';
    loadTraces();
  } catch(e) {
    document.getElementById('db-status').textContent = 'Error: ' + e.message;
  }
}

init();
</script>
</body>
</html>
"""


# --------------- main ---------------

def run_import(trace_dir, db_path, once=False):
    """Import NDJSON files into SQLite. Handles permission errors."""
    if once and os.path.exists(db_path):
        # Check if DB is fresh enough (same day)
        db_mtime = os.path.getmtime(db_path)
        if time.time() - db_mtime < 86400:
            print(f"Database exists and is recent: {db_path}", file=sys.stderr)
            return True

    print(f"Importing traces from {trace_dir} to {db_path}...", file=sys.stderr)
    total = import_traces(trace_dir, db_path)
    if total is None or total == 0:
        print("No traces imported. Check file permissions.", file=sys.stderr)
        return False
    print(f"Done: {total} records imported.", file=sys.stderr)
    return True


def main():
    parser = argparse.ArgumentParser(description="trace-llm-proxy Web Viewer")
    parser.add_argument("--trace-dir", default=DEFAULT_TRACE_DIR,
                        help=f"NDJSON traces directory (default: {DEFAULT_TRACE_DIR})")
    parser.add_argument("--db", default=DEFAULT_DB_PATH,
                        help=f"SQLite database path (default: {DEFAULT_DB_PATH})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT,
                        help=f"Web server port (default: {DEFAULT_PORT})")
    parser.add_argument("--reimport", action="store_true",
                        help="Force re-import from NDJSON files")
    parser.add_argument("--host", default="0.0.0.0",
                        help="Bind address (default: 0.0.0.0)")
    args = parser.parse_args()

    # Set global DB_PATH and TRACE_DIR for Flask routes
    global DB_PATH, TRACE_DIR
    DB_PATH = os.path.abspath(args.db)
    TRACE_DIR = os.path.abspath(args.trace_dir)

    if args.reimport:
        if os.path.exists(DB_PATH):
            os.remove(DB_PATH)

    # Import if needed
    if not os.path.exists(DB_PATH):
        ok = run_import(os.path.abspath(args.trace_dir), DB_PATH)
        if not ok:
            print("\n⚠  Could not import traces. The web UI will show errors.", file=sys.stderr)
            print("   Fix permissions with Docker:", file=sys.stderr)
            print(f"     docker compose run --rm trace-llm-proxy chmod 644 /app/traces/*.ndjson", file=sys.stderr)
            print("   Then re-run this script with --reimport", file=sys.stderr)
            # Still start the server, but it'll show errors in the UI
    else:
        print(f"Using existing database: {DB_PATH}", file=sys.stderr)

    print(f"\nStarting Trace Viewer at http://{args.host}:{args.port}", file=sys.stderr)
    print("  Press Ctrl+C to stop.", file=sys.stderr)
    app.run(host=args.host, port=args.port, debug=False)


if __name__ == "__main__":
    main()
