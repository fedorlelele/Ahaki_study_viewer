#!/usr/bin/env python3
"""Read ASV counts once, without a Supabase or administrator credential."""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from urllib.request import HTTPRedirectHandler, Request, build_opener

URL = "https://ahaki-api.fedorp4pdk.workers.dev/feedback/summary"
INBOX = "https://fedorlelele.github.io/Ahaki_study_viewer/web_app/admin.html#feedbackInbox"
CURSOR = Path(__file__).resolve().parents[1] / "output" / "feedback" / "last_id"
TOKEN_FILE = Path.home() / ".config" / "ahaki-study-viewer" / "feedback-token"
CATEGORIES = {
    "request": "改善案", "bug": "不具合", "question": "問題文・選択肢", "answer": "正答",
    "explanation": "解説", "deep_dive": "深掘り解説", "tag": "タグ", "subtopic": "小項目",
    "materials": "Q&Aなど", "other": "その他",
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def count(value):
    if type(value) is not int or not 0 <= value <= 2**53 - 1:
        raise ValueError("Invalid count")
    return value


def read_counts(after):
    token = os.environ.get("FEEDBACK_DIGEST_TOKEN")
    if token is None:
        if os.name == "posix" and TOKEN_FILE.stat().st_mode & 0o077:
            raise ValueError("Unsafe token file permissions")
        token = TOKEN_FILE.read_text(encoding="ascii")
    token = token.strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token):
        raise ValueError("FEEDBACK_DIGEST_TOKEN")
    request = Request(f"{URL}?after={count(after)}", headers={
        "Authorization": f"Bearer {token}", "Accept": "application/json", "User-Agent": "ASV-Dots/1.0"
    })
    with build_opener(NoRedirect()).open(request, timeout=20) as response:
        data = json.loads(response.read(16384))
    # Never forward arbitrary remote strings into a notification or an agent.
    if not isinstance(data, dict) or not isinstance(data.get("by_category"), dict):
        raise ValueError("Unexpected response")
    summary = {key: count(data.get(key)) for key in ("latest_id", "new_count", "active_count", "arrivals")}
    summary["by_category"] = {
        name: count(data["by_category"][name]) for name in CATEGORIES if name in data["by_category"]
    }
    if (summary["latest_id"] < after or sum(summary["by_category"].values()) != summary["arrivals"]
            or not summary["arrivals"] <= summary["new_count"] <= summary["active_count"]):
        raise ValueError("Inconsistent counts")
    return summary


def save_cursor(value):
    CURSOR.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=CURSOR.parent, delete=False) as tmp:
        tmp.write(str(count(value)) + "\n")
    os.replace(tmp.name, CURSOR)


def main(argv=None):
    parser = argparse.ArgumentParser(description="ASVのフィードバック件数を1回取得します。")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--new", action="store_true", help="前回以降の新着だけを出力し、確認位置を記録します。0件のときは出力しません。")
    mode.add_argument("--after", type=int, default=0, help="この受付番号より後を集計します。確認位置は変更しません。")
    parser.add_argument("--json", action="store_true", help="機械処理用のJSONで表示します。")
    args = parser.parse_args(argv)
    try:
        after = count(int(CURSOR.read_text())) if args.new and CURSOR.exists() else args.after
        data = read_counts(after)
        if not args.new or data["arrivals"]:
            if args.json:
                print(json.dumps(data, ensure_ascii=False), flush=True)
            else:
                detail = "、".join(f"{CATEGORIES[k]} {v}件" for k, v in data["by_category"].items())
                title = f"ASV フィードバック　新着 {data['arrivals']}件"
                print(title + (f"（{detail}）" if detail else "") + f"　未完了 {data['active_count']}件")
                print(INBOX, flush=True)
        if args.new and after != data["latest_id"]:
            save_cursor(data["latest_id"])
    except (ValueError, OSError):
        print("新着を確認できません。専用トークン、接続、確認位置ファイルを確認してください。", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
