#!/usr/bin/env python3
"""
trace-llm-proxy NDJSON 日志筛选工具

traces 目录中的 NDJSON 文件，每行是一个 JSON 对象，记录了一条完成的 LLM 代理请求。
本脚本可读取单个文件或整个目录，支持多种筛选和输出方式。

快速示例:
  # 查看所有错误请求 (status >= 400)
  python3 filter_traces.py traces/ --status-error

  # 只查某个模型
  python3 filter_traces.py traces/ --model gpt-4o

  # 慢查询
  python3 filter_traces.py traces/ --min-duration 10000

  # 只看特定路径
  python3 filter_traces.py traces/ --path /v1/chat/completions

  # 按模型分组统计
  python3 filter_traces.py traces/ --group-by model --stats

  # 只输出关键字段
  python3 filter_traces.py traces/ --select trace_id,model,status,duration_ms

  # 按时间范围 + CSV 导出
  python3 filter_traces.py traces/ --since "2026-06-27" --until "2026-06-28" --csv

  # 全局概要统计
  python3 filter_traces.py traces/ --summary

  # 只计数
  python3 filter_traces.py traces/ --status-error --count
"""

import argparse
import csv
import glob
import json
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime


def read_traces(paths):
    for path in paths:
        if os.path.isdir(path):
            files = sorted(glob.glob(os.path.join(path, "trace-*.ndjson")))
        else:
            files = [path]
        for fname in files:
            try:
                with open(fname, "r", encoding="utf-8") as fh:
                    for lineno, line in enumerate(fh, start=1):
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            yield fname, lineno, json.loads(line)
                        except json.JSONDecodeError as exc:
                            print("WARN: {}:{} JSON parse failed: {}".format(
                                fname, lineno, exc), file=sys.stderr)
            except PermissionError:
                print("WARN: Permission denied: {}".format(fname), file=sys.stderr)


def parse_timestamp(s):
    if not s:
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ",
                "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    try:
        first, rest = s[:26], s[26:]
        rest = rest.rstrip("Z").rstrip("+-00:00")
        return datetime.strptime(first + rest, "%Y-%m-%dT%H:%M:%S.%f")
    except ValueError:
        return None


def time_in_range(val, since, until):
    ts = parse_timestamp(val)
    if ts is None:
        return True
    if since and ts < since:
        return False
    if until and ts >= until:
        return False
    return True


def token_count(usage, *keys):
    if not usage or not isinstance(usage, dict):
        return None
    for k in keys:
        v = usage.get(k)
        if v is not None:
            try:
                return int(v)
            except (ValueError, TypeError):
                pass
    return None


def safe_int(v):
    try:
        return int(v)
    except (ValueError, TypeError):
        return None


def make_filter(opts):
    checks = []
    status_min, status_max = opts.status_min, opts.status_max
    if opts.status_error:
        status_min = max(status_min or 400, 400) if status_min else 400
    if status_min is not None or status_max is not None:
        def check_status(rec):
            s = safe_int(rec.get("status"))
            return (s is not None
                    and (status_min is None or s >= status_min)
                    and (status_max is None or s <= status_max))
        checks.append(check_status)
    if opts.model:
        val = opts.model
        def check_model(rec):
            return rec.get("model", "") == val
        checks.append(check_model)
    if opts.model_re:
        pat = opts.model_re
        def check_model_re(rec):
            return bool(re.search(pat, rec.get("model", "")))
        checks.append(check_model_re)
    if opts.path:
        val = opts.path
        def check_path(rec):
            return rec.get("path", "") == val
        checks.append(check_path)
    if opts.path_re:
        pat = opts.path_re
        def check_path_re(rec):
            return bool(re.search(pat, rec.get("path", "")))
        checks.append(check_path_re)
    if opts.min_duration is not None:
        val = opts.min_duration
        def check_min_dur(rec):
            d = safe_int(rec.get("duration_ms"))
            return d is not None and d >= val
        checks.append(check_min_dur)
    if opts.max_duration is not None:
        val = opts.max_duration
        def check_max_dur(rec):
            d = safe_int(rec.get("duration_ms"))
            return d is not None and d <= val
        checks.append(check_max_dur)
    if opts.error:
        def check_error(rec):
            return bool(rec.get("error"))
        checks.append(check_error)
    if opts.no_error:
        def check_no_error(rec):
            return not rec.get("error")
        checks.append(check_no_error)
    if opts.auth_hash:
        val = opts.auth_hash
        def check_auth(rec):
            return rec.get("auth_hash", "") == val
        checks.append(check_auth)
    if opts.client_ip:
        val = opts.client_ip
        def check_ip(rec):
            return rec.get("client_ip", "") == val
    if opts.session_id:
        val = opts.session_id
        def check_session_id(rec):
            sid = rec.get("session_id", "")
            if not sid:
                body = rec.get("request_body")
                if isinstance(body, dict):
                    sid = body.get("session_id", "")
            return sid == val
        checks.append(check_session_id)
        checks.append(check_ip)
    if opts.since or opts.until:
        since = parse_timestamp(opts.since) if opts.since else None
        until = parse_timestamp(opts.until) if opts.until else None
        def check_time(rec):
            return time_in_range(rec.get("started_at"), since, until)
        checks.append(check_time)
    if opts.min_input_tokens is not None or opts.max_input_tokens is not None:
        min_v, max_v = opts.min_input_tokens, opts.max_input_tokens
        def check_input_tok(rec):
            t = token_count(rec.get("usage"), "prompt_tokens", "input_tokens")
            return (t is not None
                    and (min_v is None or t >= min_v)
                    and (max_v is None or t <= max_v))
        checks.append(check_input_tok)
    if opts.min_output_tokens is not None or opts.max_output_tokens is not None:
        min_v, max_v = opts.min_output_tokens, opts.max_output_tokens
        def check_output_tok(rec):
            t = token_count(rec.get("usage"), "completion_tokens", "output_tokens")
            return (t is not None
                    and (min_v is None or t >= min_v)
                    and (max_v is None or t <= max_v))
        checks.append(check_output_tok)
    if opts.stream:
        def check_stream(rec):
            return rec.get("stream") is True
        checks.append(check_stream)
    if opts.no_stream:
        def check_no_stream(rec):
            return rec.get("stream") is False or rec.get("stream") is None
        checks.append(check_no_stream)
    if opts.request_body_match:
        pat = opts.request_body_match
        def check_req_body(rec):
            body = rec.get("request_body")
            return body is not None and bool(re.search(pat, json.dumps(body, ensure_ascii=False)))
        checks.append(check_req_body)
    if opts.response_body_match:
        pat = opts.response_body_match
        def check_resp_body(rec):
            body = rec.get("response_body")
            return body is not None and bool(re.search(pat, json.dumps(body, ensure_ascii=False)))
        checks.append(check_resp_body)
    if not checks:
        return lambda rec: True
    def combined(rec):
        for c in checks:
            if not c(rec):
                return False
        return True
    return combined


def field_value(rec, field):
    parts = field.split(".", 1)
    val = rec.get(parts[0])
    if len(parts) == 1 or val is None:
        return val
    return val.get(parts[1]) if isinstance(val, dict) else None


def format_value(v, max_str=200):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return "{:.2f}".format(v)
    s = json.dumps(v, ensure_ascii=False, default=str)
    return s[:max_str] + "..." if len(s) > max_str else s


def select_fields(rec, fields):
    return {f: field_value(rec, f) for f in fields}


def make_group_key(rec, group_by):
    return tuple(str(field_value(rec, g) or "(empty)") for g in group_by)


def compute_stats(grouped, group_by, stat_on):
    rows = []
    for key, records in sorted(grouped.items(), key=lambda x: -len(x[1])):
        vals = [safe_int(field_value(r, stat_on)) for r in records]
        vals = [v for v in vals if v is not None]
        row = dict(zip(group_by, key))
        row["count"] = len(records)
        if vals:
            sv = sorted(vals)
            row["{}_min".format(stat_on)] = min(vals)
            row["{}_max".format(stat_on)] = max(vals)
            row["{}_avg".format(stat_on)] = sum(vals) / len(vals)
            row["{}_p50".format(stat_on)] = sv[len(sv)//2]
            row["{}_p95".format(stat_on)] = sv[int(len(sv)*0.95)]
            row["{}_sum".format(stat_on)] = sum(vals)
        rows.append(row)
    return rows


def output_csv(records, opts):
    fields = ([f.strip() for f in opts.select.split(",")] if opts.select
              else ["trace_id","started_at","model","path","status","duration_ms","error"])
    writer = csv.writer(sys.stdout)
    writer.writerow(fields)
    for rec in records:
        writer.writerow([format_value(field_value(rec, f)) for f in fields])


def output_grouped(rows, group_by, stat_on):
    if not rows:
        return
    fields = list(group_by) + ["count"]
    if rows[0].get("{}_avg".format(stat_on)) is not None:
        for s in ("min","avg","p50","p95","max","sum"):
            fields.append("{}_{}".format(stat_on, s))
    widths = {}
    for f in fields:
        vals = [str(r.get(f,"")) for r in rows] + [f]
        widths[f] = max(len(v) for v in vals) + 2
    print("".join(f.ljust(widths[f]) for f in fields))
    print("-" * sum(widths.values()))
    for r in rows:
        print("".join(str(r.get(f,"")).ljust(widths[f]) for f in fields))
    print("\n总计: {} 个分组".format(len(rows)))


def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="trace-llm-proxy NDJSON 日志筛选工具",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__)
    p.add_argument("input", nargs="+", help="NDJSON 文件或 traces 目录路径")
    p.add_argument("--since", help="起始时间，如 '2026-06-27'")
    p.add_argument("--until", help="截止时间，如 '2026-06-28'")
    p.add_argument("--status-error", action="store_true", help="status >= 400")
    p.add_argument("--status-min", type=int, help="最小状态码")
    p.add_argument("--status-max", type=int, help="最大状态码")
    p.add_argument("--model", help="精确匹配模型名")
    p.add_argument("--model-re", help="正则匹配，如 'gpt-4|claude'")
    p.add_argument("--path", help="精确匹配路径")
    p.add_argument("--path-re", help="正则匹配路径")
    p.add_argument("--min-duration", type=int, help="最小时长 ms")
    p.add_argument("--max-duration", type=int, help="最大时长 ms")
    p.add_argument("--session-id", help="session_id 精确匹配")
    p.add_argument("--error", action="store_true", help="有错误信息")
    p.add_argument("--no-error", action="store_true", help="无错误")
    p.add_argument("--min-input-tokens", type=int)
    p.add_argument("--max-input-tokens", type=int)
    p.add_argument("--min-output-tokens", type=int)
    p.add_argument("--max-output-tokens", type=int)
    p.add_argument("--stream", action="store_true", help="stream=True")
    p.add_argument("--no-stream", action="store_true", help="非 stream")
    p.add_argument("--auth-hash", help="auth_hash 精确匹配")
    p.add_argument("--client-ip", help="client_ip 精确匹配")
    p.add_argument("--request-body-match", help="request_body 正则匹配")
    p.add_argument("--response-body-match", help="response_body 正则匹配")
    p.add_argument("--select", help="输出字段，逗号分隔，支持嵌套如 usage.prompt_tokens")
    p.add_argument("--csv", action="store_true", help="CSV 输出")
    p.add_argument("--limit", type=int, help="最大行数")
    p.add_argument("--sort-by", help="排序字段，加 - 前缀为降序")
    p.add_argument("--group-by", help="分组字段，逗号分隔")
    p.add_argument("--stats", action="store_true", help="显示统计 (须配合 --group-by)")
    p.add_argument("--stat-on", default="duration_ms", help="统计指标字段，默认 duration_ms")
    p.add_argument("--top", type=int, default=0, help="仅显示前 N 分组")
    p.add_argument("--summary", action="store_true", help="全局概要统计")
    p.add_argument("--count", action="store_true", help="仅输出匹配行数")
    return p.parse_args(argv)


def main():
    opts = parse_args()
    filter_fn = make_filter(opts)
    all_records = []
    for fname, lineno, rec in read_traces(opts.input):
        if filter_fn(rec):
            all_records.append(rec)
    if not all_records:
        print("无匹配记录", file=sys.stderr)
        sys.exit(0)

    if opts.summary:
        total = len(all_records)
        errors = sum(1 for r in all_records
                     if r.get("error") or safe_int(r.get("status",0)) >= 400)
        status_dist = Counter(r.get("status") for r in all_records)
        model_dist = Counter(r.get("model") or "(empty)" for r in all_records)
        path_dist = Counter(r.get("path") for r in all_records)
        durations = [safe_int(r.get("duration_ms")) for r in all_records]
        durations = [d for d in durations if d is not None]
        print("=" * 60)
        print("  全局概要")
        print("=" * 60)
        print("  总请求数:        {}".format(total))
        print("  错误请求数:      {} ({:.1f}%)".format(errors, errors/max(total,1)*100))
        if durations:
            sv = sorted(durations)
            print("  耗时 (ms):")
            print("    min:  {}".format(min(durations)))
            print("    avg:  {:.0f}".format(sum(durations)/len(durations)))
            print("    p50:  {}".format(sv[len(sv)//2]))
            print("    p95:  {}".format(sv[int(len(sv)*0.95)]))
            print("    max:  {}".format(max(durations)))
        print("\n-- 状态码分布 --")
        tm = max(status_dist.values(), default=1)
        for code, cnt in status_dist.most_common():
            print("  {:>5}  {:>6}  {}".format(code, cnt, "#" * int(cnt/tm*30)))
        print("\n-- 模型分布 (top 10) --")
        tm = max(model_dist.values(), default=1)
        for model, cnt in model_dist.most_common(10):
            print("  {:<30}  {:>6}  {}".format(model, cnt, "#" * int(cnt/tm*30)))
        print("\n-- 路径分布 (top 10) --")
        tm = max(path_dist.values(), default=1)
        for path, cnt in path_dist.most_common(10):
            print("  {:<40}  {:>6}  {}".format(path, cnt, "#" * int(cnt/tm*30)))
        return

    if opts.group_by:
        group_fields = [g.strip() for g in opts.group_by.split(",")]
        grouped = defaultdict(list)
        for rec in all_records:
            grouped[make_group_key(rec, group_fields)].append(rec)
        if opts.top > 0:
            grouped = dict(sorted(grouped.items(), key=lambda x: -len(x[1]))[:opts.top])
        if opts.stats:
            rows = compute_stats(grouped, group_fields, opts.stat_on)
            output_grouped(rows, group_fields, opts.stat_on)
        else:
            totals = sorted([(k, len(v)) for k,v in grouped.items()], key=lambda x: -x[1])
            hl = " | ".join(group_fields)
            print("{:<60}  {:>6}".format(hl, "count"))
            print("-" * 70)
            for key, cnt in totals:
                print("{:<60}  {:>6}".format(" | ".join(key), cnt))
            print("\n总计: {} 个分组, {} 条记录".format(len(totals), len(all_records)))
        return

    if opts.count:
        print(len(all_records))
        return

    if opts.sort_by:
        desc = opts.sort_by.startswith("-")
        field = opts.sort_by.lstrip("-")
        def sort_key(rec):
            v = field_value(rec, field)
            if isinstance(v, (int, float)):
                return (1, v)
            if isinstance(v, str):
                return (0, v)
            return (0, "")
        all_records.sort(key=sort_key, reverse=desc)

    if opts.limit:
        all_records = all_records[:opts.limit]

    if opts.csv:
        output_csv(all_records, opts)
    else:
        if opts.select:
            fields = [f.strip() for f in opts.select.split(",")]
            for rec in all_records:
                print(json.dumps(select_fields(rec, fields), ensure_ascii=False, default=str))
        else:
            for rec in all_records:
                print(json.dumps(rec, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
