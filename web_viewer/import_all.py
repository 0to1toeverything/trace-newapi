#!/usr/bin/env python3
"""
通过 perl 子进程读取 NDJSON 文件并导入 SQLite。
perl 可以访问这些文件（Python 不行），所以需要用 perl 来读取。
"""
import json
import sqlite3
import subprocess
import sys
import os
import re

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "traces.db")
TRACE_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "traces")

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

def safe_int(v):
    try:
        return int(v)
    except (ValueError, TypeError):
        return None

def to_json_str(obj):
    if obj is None:
        return None
    return json.dumps(obj, ensure_ascii=False, default=str)

def import_via_perl():
    """通过 perl 子进程读取所有 NDJSON 文件。"""
    conn = sqlite3.connect(DB_PATH)
    conn.executescript(SCHEMA)
    conn.execute("DELETE FROM traces")
    conn.commit()

    # Perl 脚本：读取每个文件并输出每行
    perl_code = '''
use strict;
use warnings;
use JSON::PP;

my $dir = "$ENV{TRACE_DIR}";
opendir(my $dh, $dir) or die $!;
my @files = sort grep { /^trace-.*\\.ndjson$/ } readdir($dh);
closedir($dh);

$| = 1;  # 无缓冲输出

for my $f (@files) {
    open(my $fh, "<", "$dir/$f") or do { warn "SKIP $f: $!\\n"; next; };
    while (my $line = <$fh>) {
        chomp $line;
        next unless $line;
        # 快速验证（非空且以 { 开头）
        if (substr($line, 0, 1) eq "{") {
            print $line . "\\n";
        }
    }
    close($fh);
    print STDERR "Done: $f\\n";
}
'''

    try:
        proc = subprocess.Popen(
            ["perl", "-e", perl_code],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={**os.environ, "TRACE_DIR": TRACE_DIR},
            bufsize=1,
            universal_newlines=True,
        )
    except FileNotFoundError:
        print("ERROR: perl not found", file=sys.stderr)
        sys.exit(1)

    total = 0
    inserted = 0
    batch = []

    for line in proc.stdout:
        total += 1
        line = line.strip()
        if not line:
            continue

        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue

        inserted += 1

        req_body = to_json_str(rec.get("request_body"))
        resp_body = to_json_str(rec.get("response_body"))
        usage = to_json_str(rec.get("usage"))
        provider_meta = to_json_str(rec.get("provider_metadata"))
        extra = to_json_str(rec.get("extra"))
        req_body_obj = rec.get("request_body")
        session_id = None
        if isinstance(req_body_obj, dict) and req_body_obj.get("session_id"):
            session_id = req_body_obj["session_id"]
        elif rec.get("session_id"):
            session_id = rec["session_id"]

        stream_val = rec.get("stream")
        if stream_val is True:
            stream_int = 1
        elif stream_val is False:
            stream_int = 0
        else:
            stream_int = None

        batch.append((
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
            req_body,
            resp_body,
            usage,
            provider_meta,
            extra,
            session_id,
            None,
            None,
        ))

        if len(batch) >= 500:
            conn.executemany("""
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
            """, batch)
            conn.commit()
            batch = []
            print(f"  {inserted} records...", file=sys.stderr)

    if batch:
        conn.executemany("""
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
        """, batch)
        conn.commit()

    conn.commit()
    conn.close()

    # 收集 stderr
    stderr_output = proc.stderr.read() if proc.stderr else ""

    print(f"\nDone! Total: {total} lines, Inserted: {inserted}", file=sys.stderr)
    if stderr_output:
        for line in stderr_output.strip().split("\n"):
            print(f"  perl: {line}", file=sys.stderr)

if __name__ == "__main__":
    import_via_perl()
