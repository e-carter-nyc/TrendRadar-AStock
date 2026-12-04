# coding=utf-8
"""
TrendRadar A 股产业情报系统 · 运维与数据导出辅助工具

定位：
- 不修改 TrendRadar 核心源码（trendradar/），确保后续可顺畅同步上游版本。
- 复用项目自带依赖（boto3、requests、pytz、sqlite3），零额外费用与依赖。

支持子命令：
  1. post-run       运行后自动执行：R2 每日结构化导出（CSV/JSON/Markdown）、配置备份、
                    R2 免费额度监控、数据源健康检测、上游版本检查、7天签到到期提醒。
  2. notify-failure 工作流异常失败或试用期到期时，向飞书发送运维告警。
  3. test-alert     发送一条飞书运维告警通路自检消息，用于验收测试。
  4. query          按关键词/日期范围查询 R2 或本地历史 SQLite，并导出 CSV/JSON/Markdown。
"""

import argparse
import csv
import json
import os
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
import pytz
import requests

TZ = pytz.timezone("Asia/Shanghai")
R2_FREE_STORAGE_MB = 10240.0  # Cloudflare R2 免费存储额度：10 GB
R2_WARN_RATIO = 0.70          # 达到 70%（约 7 GB）时触发飞书告警
UPSTREAM_VERSION_URL = "https://raw.githubusercontent.com/sansan0/TrendRadar/refs/heads/master/version"

# 信息源可信度分级（用于导出结构化档案时显式区分官方确认与媒体报道）
SOURCE_TIER_MAP = {
    # 一手官方新闻室 / 投资者关系（官方确认）
    "nvidia-newsroom": "官方确认(企业新闻室/IR)",
    "openai-news": "官方确认(企业官方发布)",
    "google-ai-blog": "官方确认(企业官方发布)",
    "apple-newsroom": "官方确认(企业新闻室/IR)",
    "amd-ir": "官方确认(投资者关系IR)",
    "intel-ir": "官方确认(投资者关系IR)",
    # 主流中文财经快讯（媒体快讯/转发公告与政策）
    "cls-telegraph": "主流财经快讯(常含交易所/部委转发)",
    "cls-hot": "主流财经热榜",
    "cls-depth": "主流财经深度报道",
    "wallstreetcn-quick": "主流财经快讯",
    "wallstreetcn-hot": "主流财经热榜",
    "wallstreetcn-news": "主流财经报道",
    "jin10": "主流财经快讯(宏观/大宗/公告)",
    "gelonghui": "主流财经事件快讯",
    "fastbull-news": "海外财经头条",
    "mktnews-flash": "海外市场快讯",
    "investing-cn-stock": "财经媒体RSS",
    "investing-cn-news": "财经媒体RSS",
    "ft-chinese": "国际财经媒体RSS",
    "wsj-markets": "国际财经媒体RSS",
    "cnbc-tech": "国际财经科技媒体RSS",
    # 垂直产业与政经媒体
    "qbitai": "垂直科技媒体RSS",
    "tmtpost": "垂直产业科技媒体RSS",
    "semiengineering": "海外半导体专业媒体RSS",
    "thepaper": "综合政经媒体",
    "zaobao": "海外华文政经媒体",
    "cankaoxiaoxi": "国际资讯媒体",
    # 市场情绪风向（非官方确认，仅供参考）
    "xueqiu-hotstock": "市场情绪热度榜(非官方公告)",
}


def now_bj() -> datetime:
    return datetime.now(TZ)


def today_str() -> str:
    return now_bj().strftime("%Y-%m-%d")


def get_s3_client():
    bucket = os.environ.get("S3_BUCKET_NAME", "").strip()
    endpoint = os.environ.get("S3_ENDPOINT_URL", "").strip()
    ak = os.environ.get("S3_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("S3_SECRET_ACCESS_KEY", "").strip()
    region = os.environ.get("S3_REGION", "").strip() or "auto"
    if not (bucket and endpoint and ak and sk):
        return None, ""
    cfg = BotoConfig(s3={"addressing_style": "virtual"}, signature_version="s3v4")
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name=region,
        config=cfg,
    )
    return client, bucket


def send_feishu_text(title: str, lines: List[str]) -> bool:
    webhook = os.environ.get("FEISHU_WEBHOOK_URL", "").strip()
    if not webhook:
        print("[运维告警] 未配置 FEISHU_WEBHOOK_URL，跳过飞书发送")
        return False
    # 支持分号分隔多账号，发送至第一个渠道
    target_url = webhook.split(";")[0].strip()
    content_text = f"{title}\n" + "\n".join(lines)
    payload = {
        "msg_type": "text",
        "content": {"text": content_text},
    }
    try:
        resp = requests.post(target_url, json=payload, timeout=15)
        data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
        if resp.status_code == 200 and data.get("code", 0) == 0 and data.get("StatusCode", 0) == 0:
            print(f"[运维告警] 飞书发送成功: {title}")
            return True
        print(f"[运维告警] 飞书返回异常: HTTP {resp.status_code} {resp.text[:200]}")
        return False
    except Exception as e:
        print(f"[运维告警] 飞书发送失败: {e}")
        return False


def load_r2_json(s3, bucket: str, key: str) -> Dict:
    if not s3:
        return {}
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except ClientError:
        return {}
    except Exception:
        return {}


def save_r2_bytes(s3, bucket: str, key: str, data: bytes, content_type: str = "application/octet-stream") -> bool:
    if not s3:
        return False
    try:
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=data,
            ContentLength=len(data),
            ContentType=content_type,
        )
        return True
    except Exception as e:
        print(f"[R2上传] 失败 {key}: {e}")
        return False


def should_send_alert(alert_state: Dict, alert_key: str, cooldown_hours: float) -> bool:
    last_ts = alert_state.get(alert_key)
    if not last_ts:
        return True
    try:
        last_dt = datetime.fromisoformat(last_ts)
        if last_dt.tzinfo is None:
            last_dt = TZ.localize(last_dt)
        return (now_bj() - last_dt).total_seconds() >= cooldown_hours * 3600
    except Exception:
        return True


def mark_alert_sent(alert_state: Dict, alert_key: str) -> None:
    alert_state[alert_key] = now_bj().isoformat()


def download_db_from_r2(s3, bucket: str, key: str, dest: Path) -> bool:
    try:
        resp = s3.get_object(Bucket=bucket, Key=key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        with open(dest, "wb") as f:
            for chunk in resp["Body"].iter_chunks(chunk_size=1024 * 1024):
                f.write(chunk)
        return True
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchKey", "NotFound"):
            return False
        print(f"[R2下载] {key} 失败: {e}")
        return False
    except Exception as e:
        print(f"[R2下载] {key} 异常: {e}")
        return False


def read_news_db(db_path: Path) -> Tuple[List[Dict], Dict]:
    if not db_path.exists():
        return [], {}
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        SELECT n.id, n.title, n.platform_id, COALESCE(p.name, n.platform_id) AS platform_name,
               n.rank, n.url, n.mobile_url, n.first_crawl_time, n.last_crawl_time, n.crawl_count
        FROM news_items n
        LEFT JOIN platforms p ON n.platform_id = p.id
        ORDER BY n.crawl_count DESC, n.rank ASC, n.first_crawl_time DESC
        """
    )
    items = []
    for r in cur.fetchall():
        pid = r["platform_id"]
        cur.execute(
            "SELECT rank, crawl_time FROM rank_history WHERE news_item_id = ? ORDER BY crawl_time ASC",
            (r["id"],),
        )
        ranks = [row["rank"] for row in cur.fetchall()]
        items.append(
            {
                "id": r["id"],
                "title": r["title"],
                "platform_id": pid,
                "platform_name": r["platform_name"],
                "source_tier": SOURCE_TIER_MAP.get(pid, "媒体报道"),
                "current_rank": r["rank"],
                "best_rank": min(ranks) if ranks else r["rank"],
                "rank_trajectory": ranks,
                "first_crawl_time": r["first_crawl_time"],
                "last_crawl_time": r["last_crawl_time"],
                "crawl_count": r["crawl_count"],
                "url": r["url"] or r["mobile_url"] or "",
            }
        )

    # 读取来源健康状态（最近 3 次抓取）
    cur.execute("SELECT id, crawl_time FROM crawl_records ORDER BY id DESC LIMIT 3")
    recent_records = cur.fetchall()
    health = {"crawl_runs_today": 0, "latest_success": [], "latest_failed": [], "consecutive_failed": []}
    cur.execute("SELECT COUNT(*) FROM crawl_records")
    health["crawl_runs_today"] = cur.fetchone()[0]

    if recent_records:
        latest_id = recent_records[0]["id"]
        cur.execute(
            "SELECT platform_id, status FROM crawl_source_status WHERE crawl_record_id = ?",
            (latest_id,),
        )
        for row in cur.fetchall():
            if row["status"] == "success":
                health["latest_success"].append(row["platform_id"])
            else:
                health["latest_failed"].append(row["platform_id"])

        if len(recent_records) >= 3:
            ids = [r["id"] for r in recent_records]
            placeholders = ",".join("?" for _ in ids)
            cur.execute(
                f"""
                SELECT platform_id, COUNT(*) AS fail_cnt
                FROM crawl_source_status
                WHERE crawl_record_id IN ({placeholders}) AND status = 'failed'
                GROUP BY platform_id
                HAVING fail_cnt >= 3
                """,
                ids,
            )
            health["consecutive_failed"] = [row["platform_id"] for row in cur.fetchall()]

    conn.close()
    return items, health


def read_rss_db(db_path: Path) -> Tuple[List[Dict], Dict]:
    if not db_path.exists():
        return [], {}
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        SELECT r.id, r.title, r.feed_id, COALESCE(f.name, r.feed_id) AS feed_name,
               r.url, r.published_at, r.first_crawl_time, r.last_crawl_time, r.crawl_count, r.summary
        FROM rss_items r
        LEFT JOIN rss_feeds f ON r.feed_id = f.id
        ORDER BY COALESCE(r.published_at, r.first_crawl_time) DESC
        """
    )
    items = []
    for row in cur.fetchall():
        fid = row["feed_id"]
        items.append(
            {
                "id": row["id"],
                "title": row["title"],
                "feed_id": fid,
                "feed_name": row["feed_name"],
                "source_tier": SOURCE_TIER_MAP.get(fid, "RSS媒体源"),
                "published_at": row["published_at"] or "",
                "first_crawl_time": row["first_crawl_time"],
                "last_crawl_time": row["last_crawl_time"],
                "crawl_count": row["crawl_count"],
                "url": row["url"] or "",
                "summary": (row["summary"] or "")[:300],
            }
        )

    cur.execute("SELECT id, crawl_time FROM rss_crawl_records ORDER BY id DESC LIMIT 3")
    recent_records = cur.fetchall()
    health = {"crawl_runs_today": 0, "latest_success": [], "latest_failed": [], "consecutive_failed": []}
    cur.execute("SELECT COUNT(*) FROM rss_crawl_records")
    health["crawl_runs_today"] = cur.fetchone()[0]

    if recent_records:
        latest_id = recent_records[0]["id"]
        cur.execute(
            "SELECT feed_id, status FROM rss_crawl_status WHERE crawl_record_id = ?",
            (latest_id,),
        )
        for row in cur.fetchall():
            if row["status"] == "success":
                health["latest_success"].append(row["feed_id"])
            else:
                health["latest_failed"].append(row["feed_id"])

        if len(recent_records) >= 3:
            ids = [r["id"] for r in recent_records]
            placeholders = ",".join("?" for _ in ids)
            cur.execute(
                f"""
                SELECT feed_id, COUNT(*) AS fail_cnt
                FROM rss_crawl_status
                WHERE crawl_record_id IN ({placeholders}) AND status = 'failed'
                GROUP BY feed_id
                HAVING fail_cnt >= 3
                """,
                ids,
            )
            health["consecutive_failed"] = [row["feed_id"] for row in cur.fetchall()]

    conn.close()
    return items, health


def build_csv_bytes(rows: List[Dict], fieldnames: List[str]) -> bytes:
    from io import StringIO

    buf = StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        flat = {}
        for k in fieldnames:
            v = row.get(k, "")
            if isinstance(v, (list, dict)):
                v = json.dumps(v, ensure_ascii=False)
            flat[k] = v
        writer.writerow(flat)
    # UTF-8 with BOM，确保 macOS Numbers / Excel 直接双击打开中文不乱码
    return buf.getvalue().encode("utf-8-sig")


def build_daily_markdown(date_str: str, news_items: List[Dict], rss_items: List[Dict]) -> str:
    lines = [
        f"# A 股产业情报每日归档 ({date_str} · 北京时间)",
        "",
        f"> 生成时间：{now_bj().strftime('%Y-%m-%d %H:%M:%S')} (Asia/Shanghai)  ",
        f"> 收录统计：热榜/快讯 {len(news_items)} 条（去重后），RSS 官方/外媒 {len(rss_items)} 条（去重后）  ",
        "> 用途说明：本文件可直接复制给 ChatGPT Pro / Google AI Pro 进行题材持续性与板块催化复盘。",
        "> 信息分级提示：已标注【官方确认】与【主流财经快讯/媒体报道/市场情绪】，请勿将媒体报道或情绪榜等同于官方公告。",
        "",
        "## 一、高频持续发酵财经快讯 / 热榜（按抓取频次与排名排序，前 60 条）",
        "",
    ]
    for idx, it in enumerate(news_items[:60], 1):
        rank_str = f"当前#{it['current_rank']} / 最高#{it['best_rank']}"
        time_str = f"首见 {it['first_crawl_time']} → 末见 {it['last_crawl_time']} (共{it['crawl_count']}次)"
        link = f"[原文]({it['url']})" if it["url"] else ""
        lines.append(
            f"{idx}. **[{it['platform_name']} · {it['source_tier']}]** {it['title']} — {rank_str} | {time_str} {link}"
        )

    lines.extend([
        "",
        "## 二、海内外官方新闻室 / 科技财经 RSS（按时间倒序，前 40 条）",
        "",
    ])
    for idx, it in enumerate(rss_items[:40], 1):
        pub = it["published_at"] or it["first_crawl_time"]
        link = f"[原文]({it['url']})" if it["url"] else ""
        lines.append(
            f"{idx}. **[{it['feed_name']} · {it['source_tier']}]** {it['title']} — 发布/首见 {pub} {link}"
        )
    lines.append("")
    return "\n".join(lines)


def check_r2_quota(s3, bucket: str) -> Tuple[int, float]:
    total_objects = 0
    total_bytes = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            total_objects += 1
            total_bytes += int(obj.get("Size", 0))
    total_mb = total_bytes / (1024.0 * 1024.0)
    ratio = total_mb / R2_FREE_STORAGE_MB
    print(
        f"[R2配额监控] 存储桶: {bucket} | 对象数: {total_objects} | "
        f"已用空间: {total_mb:.2f} MB / {R2_FREE_STORAGE_MB:.0f} MB ({ratio * 100:.2f}%)"
    )
    return total_objects, total_mb


def backup_configs_to_r2(s3, bucket: str) -> int:
    files = [
        Path("config/config.yaml"),
        Path("config/frequency_words.txt"),
        Path("config/timeline.yaml"),
    ]
    uploaded = 0
    for p in files:
        if p.exists():
            data = p.read_bytes()
            if save_r2_bytes(s3, bucket, f"backups/config/latest/{p.name}", data, "text/plain; charset=utf-8"):
                uploaded += 1
    print(f"[配置备份] 已同步 {uploaded}/{len(files)} 份核心配置快照至 R2 (backups/config/latest/)")
    return uploaded


def check_upstream_version() -> Optional[Tuple[str, str]]:
    local_file = Path("version")
    if not local_file.exists():
        return None
    local_ver = local_file.read_text(encoding="utf-8").strip()
    try:
        resp = requests.get(UPSTREAM_VERSION_URL, timeout=10)
        if resp.status_code == 200:
            upstream_ver = resp.text.strip()
            print(f"[版本检查] 当前版本: v{local_ver} | 上游最新版: v{upstream_ver}")
            if upstream_ver and upstream_ver != local_ver:
                return local_ver, upstream_ver
    except Exception as e:
        print(f"[版本检查] 跳过（网络异常: {e}）")
    return None


def cmd_post_run(_args) -> int:
    date_str = today_str()
    s3, bucket = get_s3_client()
    repo = os.environ.get("GITHUB_REPOSITORY", "e-carter-nyc/TrendRadar-AStock")
    days_left_raw = os.environ.get("DAYS_LEFT", "").strip()

    if not s3:
        print("[运维检查] 未检测到 R2 S3 环境变量，跳过云端归档与配额监控")
        return 0

    alert_state_key = "meta/ops_alerts.json"
    alert_state = load_r2_json(s3, bucket, alert_state_key)
    alert_state_dirty = False

    with tempfile.TemporaryDirectory(prefix="astock_ops_") as tmp:
        tmp_dir = Path(tmp)
        news_db = tmp_dir / f"news_{date_str}.db"
        rss_db = tmp_dir / f"rss_{date_str}.db"

        has_news = download_db_from_r2(s3, bucket, f"news/{date_str}.db", news_db)
        has_rss = download_db_from_r2(s3, bucket, f"rss/{date_str}.db", rss_db)

        news_items, news_health = read_news_db(news_db) if has_news else ([], {})
        rss_items, rss_health = read_rss_db(rss_db) if has_rss else ([], {})

        # 1. 导出每日结构化档案到 R2 (exports/YYYY-MM-DD/)
        export_prefix = f"exports/{date_str}"
        if news_items or rss_items:
            news_json_bytes = json.dumps(
                {"date": date_str, "generated_at": now_bj().isoformat(), "count": len(news_items), "items": news_items},
                ensure_ascii=False,
                indent=2,
            ).encode("utf-8")
            rss_json_bytes = json.dumps(
                {"date": date_str, "generated_at": now_bj().isoformat(), "count": len(rss_items), "items": rss_items},
                ensure_ascii=False,
                indent=2,
            ).encode("utf-8")
            news_csv_bytes = build_csv_bytes(
                news_items,
                [
                    "platform_id", "platform_name", "source_tier", "title",
                    "current_rank", "best_rank", "crawl_count",
                    "first_crawl_time", "last_crawl_time", "url",
                ],
            )
            rss_csv_bytes = build_csv_bytes(
                rss_items,
                [
                    "feed_id", "feed_name", "source_tier", "title",
                    "published_at", "first_crawl_time", "last_crawl_time",
                    "crawl_count", "url",
                ],
            )
            md_bytes = build_daily_markdown(date_str, news_items, rss_items).encode("utf-8")

            ok_cnt = 0
            for fname, blob, ctype in [
                ("news.json", news_json_bytes, "application/json; charset=utf-8"),
                ("news.csv", news_csv_bytes, "text/csv; charset=utf-8"),
                ("rss.json", rss_json_bytes, "application/json; charset=utf-8"),
                ("rss.csv", rss_csv_bytes, "text/csv; charset=utf-8"),
                ("daily_brief.md", md_bytes, "text/markdown; charset=utf-8"),
            ]:
                if save_r2_bytes(s3, bucket, f"{export_prefix}/{fname}", blob, ctype):
                    ok_cnt += 1
            print(
                f"[每日归档导出] 已上传 {ok_cnt}/5 个结构化文件至 R2 {export_prefix}/ "
                f"(新闻 {len(news_items)} 条，RSS {len(rss_items)} 条)"
            )

        # 2. 数据源健康检测
        if news_health:
            succ = len(news_health.get("latest_success", []))
            fail = len(news_health.get("latest_failed", []))
            consec = news_health.get("consecutive_failed", [])
            print(
                f"[信源健康·热榜] 今日抓取 {news_health.get('crawl_runs_today', 0)} 次 | "
                f"本次成功 {succ} / 失败 {fail} | 连续3次失败: {consec or '无'}"
            )
            total = succ + fail
            if (total > 0 and fail / total >= 0.4) or consec:
                akey = f"source_health_news_{date_str}"
                if should_send_alert(alert_state, akey, cooldown_hours=6):
                    send_feishu_text(
                        "⚠️ TrendRadar 数据源异常提醒（财经热榜）",
                        [
                            f"时间：{now_bj().strftime('%Y-%m-%d %H:%M')} (北京时间)",
                            f"最新状态：成功 {succ} 个 / 失败 {fail} 个",
                            f"本次失败源：{', '.join(news_health.get('latest_failed', [])) or '无'}",
                            f"连续3次失败源：{', '.join(consec) or '无'}",
                            f"查看日志：https://github.com/{repo}/actions",
                        ],
                    )
                    mark_alert_sent(alert_state, akey)
                    alert_state_dirty = True

        if rss_health:
            succ = len(rss_health.get("latest_success", []))
            fail = len(rss_health.get("latest_failed", []))
            consec = rss_health.get("consecutive_failed", [])
            print(
                f"[信源健康·RSS] 今日抓取 {rss_health.get('crawl_runs_today', 0)} 次 | "
                f"本次成功 {succ} / 失败 {fail} | 连续3次失败: {consec or '无'}"
            )
            total = succ + fail
            if (total > 0 and fail / total >= 0.5) or len(consec) >= 3:
                akey = f"source_health_rss_{date_str}"
                if should_send_alert(alert_state, akey, cooldown_hours=12):
                    send_feishu_text(
                        "⚠️ TrendRadar 数据源异常提醒（RSS 订阅）",
                        [
                            f"时间：{now_bj().strftime('%Y-%m-%d %H:%M')} (北京时间)",
                            f"最新状态：成功 {succ} 个 / 失败 {fail} 个",
                            f"连续3次失败源：{', '.join(consec) or '无'}",
                            f"查看日志：https://github.com/{repo}/actions",
                        ],
                    )
                    mark_alert_sent(alert_state, akey)
                    alert_state_dirty = True

    # 3. 核心配置备份至 R2
    backup_configs_to_r2(s3, bucket)

    # 4. R2 免费存储空间配额监控
    obj_count, used_mb = check_r2_quota(s3, bucket)
    if used_mb / R2_FREE_STORAGE_MB >= R2_WARN_RATIO:
        akey = "r2_quota_warn"
        if should_send_alert(alert_state, akey, cooldown_hours=24):
            send_feishu_text(
                "⚠️ Cloudflare R2 免费存储额度预警",
                [
                    f"存储桶：{bucket}",
                    f"已用空间：{used_mb:.2f} MB / {R2_FREE_STORAGE_MB:.0f} MB ({used_mb / R2_FREE_STORAGE_MB * 100:.1f}%)",
                    f"对象总数：{obj_count}",
                    "建议：调小 config/config.yaml 中的 storage.remote.retention_days，避免超出 10 GB 免费额度。",
                ],
            )
            mark_alert_sent(alert_state, akey)
            alert_state_dirty = True

    # 5. 上游版本更新检查
    ver_diff = check_upstream_version()
    if ver_diff:
        local_v, up_v = ver_diff
        akey = f"upstream_ver_{up_v}"
        if should_send_alert(alert_state, akey, cooldown_hours=24 * 14):
            send_feishu_text(
                "ℹ️ TrendRadar 上游新版本可用",
                [
                    f"当前版本：v{local_v} → 最新版本：v{up_v}",
                    "更新说明：https://github.com/sansan0/TrendRadar/releases",
                    "注：不会自动覆盖你的定制配置，请按需参考手册同步。",
                ],
            )
            mark_alert_sent(alert_state, akey)
            alert_state_dirty = True

    # 6. 合规的 7 天签到到期前飞书提醒（不自动签到，不绕过官方机制）
    if days_left_raw.isdigit():
        days_left = int(days_left_raw)
        print(f"[签到提醒检查] 当前试用周期剩余: {days_left} 天")
        if days_left <= 1:
            akey = f"checkin_remind_{date_str}"
            if should_send_alert(alert_state, akey, cooldown_hours=12):
                send_feishu_text(
                    f"⏰ TrendRadar 7天签到提醒（剩余约 {days_left} 天）",
                    [
                        "为避免云端定时采集暂停，请抽 10 秒完成一次手动签到：",
                        f"1. 打开：https://github.com/{repo}/actions/workflows/clean-crawler.yml",
                        "2. 点击右侧「Run workflow」→ 再点绿色「Run workflow」确认即可重置 7 天周期。",
                        "提示：若已过期停用，签到后需进入 Get Hot News 点击「Enable workflow」。",
                    ],
                )
                mark_alert_sent(alert_state, akey)
                alert_state_dirty = True

    if alert_state_dirty:
        save_r2_bytes(
            s3,
            bucket,
            alert_state_key,
            json.dumps(alert_state, ensure_ascii=False, indent=2).encode("utf-8"),
            "application/json; charset=utf-8",
        )

    return 0


def cmd_notify_failure(_args) -> int:
    repo = os.environ.get("GITHUB_REPOSITORY", "e-carter-nyc/TrendRadar-AStock")
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    expired = os.environ.get("TRIAL_EXPIRED", "false").lower() == "true"
    run_url = f"https://github.com/{repo}/actions/runs/{run_id}" if run_id else f"https://github.com/{repo}/actions"

    if expired:
        title = "🚨 TrendRadar 7天签到已到期，采集已暂停"
        lines = [
            f"时间：{now_bj().strftime('%Y-%m-%d %H:%M')} (北京时间)",
            "恢复步骤（仅需 20 秒）：",
            f"1. 运行 Check In 签到：https://github.com/{repo}/actions/workflows/clean-crawler.yml",
            f"2. 重新启用 Get Hot News：https://github.com/{repo}/actions/workflows/crawler.yml （点击 Enable workflow）",
        ]
    else:
        title = "🚨 TrendRadar 云端采集工作流运行失败"
        lines = [
            f"时间：{now_bj().strftime('%Y-%m-%d %H:%M')} (北京时间)",
            "系统已自动重试但本次仍失败，建议查看运行日志排查网络/数据源/密钥状态：",
            f"日志链接：{run_url}",
        ]
    send_feishu_text(title, lines)
    return 0


def cmd_test_alert(_args) -> int:
    repo = os.environ.get("GITHUB_REPOSITORY", "e-carter-nyc/TrendRadar-AStock")
    ok = send_feishu_text(
        "✅ TrendRadar 运维告警通道验收测试",
        [
            f"测试时间：{now_bj().strftime('%Y-%m-%d %H:%M:%S')} (北京时间)",
            "用途：验证「工作流失败告警 / 7天签到提醒 / R2额度预警 / 信源异常检测」飞书推送通路正常。",
            f"仓库地址：https://github.com/{repo}",
        ],
    )
    return 0 if ok else 1


def cmd_query(args) -> int:
    """按关键词和天数查询 R2 或本地 SQLite 历史情报，支持导出 CSV / JSON / Markdown。"""
    s3, bucket = get_s3_client()
    keyword = (args.keyword or "").strip().lower()
    platform_filter = (args.platform or "").strip().lower()
    days = max(1, int(args.days))

    matched_news: List[Dict] = []
    matched_rss: List[Dict] = []

    with tempfile.TemporaryDirectory(prefix="astock_query_") as tmp:
        tmp_dir = Path(tmp)
        for offset in range(days):
            d_str = (now_bj() - timedelta(days=offset)).strftime("%Y-%m-%d")
            local_news = Path("output/news") / f"{d_str}.db"
            local_rss = Path("output/rss") / f"{d_str}.db"

            if not local_news.exists() and s3:
                local_news = tmp_dir / f"news_{d_str}.db"
                download_db_from_r2(s3, bucket, f"news/{d_str}.db", local_news)
            if not local_rss.exists() and s3:
                local_rss = tmp_dir / f"rss_{d_str}.db"
                download_db_from_r2(s3, bucket, f"rss/{d_str}.db", local_rss)

            if local_news.exists():
                items, _ = read_news_db(local_news)
                for it in items:
                    if keyword and keyword not in it["title"].lower():
                        continue
                    if platform_filter and platform_filter not in it["platform_id"].lower():
                        continue
                    it["date"] = d_str
                    matched_news.append(it)

            if local_rss.exists():
                items, _ = read_rss_db(local_rss)
                for it in items:
                    if keyword and keyword not in (it["title"] + " " + it["summary"]).lower():
                        continue
                    if platform_filter and platform_filter not in it["feed_id"].lower():
                        continue
                    it["date"] = d_str
                    matched_rss.append(it)

    print(f"[历史查询] 最近 {days} 天 | 关键词='{args.keyword or '*'}' | 命中热榜 {len(matched_news)} 条, RSS {len(matched_rss)} 条")

    out_path = Path(args.out) if args.out else None
    if args.format == "json":
        payload = json.dumps(
            {"keyword": args.keyword, "days": days, "news": matched_news, "rss": matched_rss},
            ensure_ascii=False,
            indent=2,
        )
        if out_path:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(payload, encoding="utf-8")
            print(f"[历史查询] 已导出 JSON: {out_path}")
        else:
            print(payload[:3000])
    elif args.format == "csv":
        data = build_csv_bytes(
            matched_news,
            ["date", "platform_id", "platform_name", "source_tier", "title", "current_rank", "best_rank", "crawl_count", "first_crawl_time", "last_crawl_time", "url"],
        )
        if out_path:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_bytes(data)
            print(f"[历史查询] 已导出 CSV: {out_path}")
        else:
            print(data.decode("utf-8-sig")[:3000])
    else:
        lines = [f"# 历史情报查询结果（关键词：{args.keyword or '全部'}，近 {days} 天）", ""]
        for it in matched_news[:50]:
            lines.append(f"- [{it['date']} {it['first_crawl_time']}][{it['platform_name']}] {it['title']} ({it['url']})")
        for it in matched_rss[:30]:
            lines.append(f"- [{it['date']}][{it['feed_name']}] {it['title']} ({it['url']})")
        md = "\n".join(lines)
        if out_path:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(md, encoding="utf-8")
            print(f"[历史查询] 已导出 Markdown: {out_path}")
        else:
            print(md)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="TrendRadar A 股情报运维与导出工具")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("post-run", help="运行后导出结构化归档、备份配置并执行健康/配额/签到提醒检查")
    sub.add_parser("notify-failure", help="工作流失败或到期时发送飞书告警")
    sub.add_parser("test-alert", help="发送一条飞书运维告警测试消息")

    pq = sub.add_parser("query", help="查询历史情报并导出 CSV/JSON/Markdown")
    pq.add_argument("--keyword", default="", help="标题关键词（留空返回全部）")
    pq.add_argument("--platform", default="", help="平台/RSS ID 过滤")
    pq.add_argument("--days", type=int, default=7, help="回溯天数（默认 7）")
    pq.add_argument("--format", choices=["md", "json", "csv"], default="md", help="输出格式")
    pq.add_argument("--out", default="", help="输出文件路径（留空打印到终端）")

    args = parser.parse_args()
    if args.command == "post-run":
        return cmd_post_run(args)
    if args.command == "notify-failure":
        return cmd_notify_failure(args)
    if args.command == "test-alert":
        return cmd_test_alert(args)
    if args.command == "query":
        return cmd_query(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
