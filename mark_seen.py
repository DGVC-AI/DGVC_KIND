"""Mark a local KIND snapshot as processed after both parsers succeed."""
import json
import os
from datetime import datetime
from pathlib import Path

import gspread


def main():
    path = Path(os.getenv("RAW_LOCAL_PATH", "kind_raw_records.json"))
    if not path.exists():
        print("[SEEN] local RAW snapshot not found; nothing to mark")
        return

    rows = json.loads(path.read_text(encoding="utf-8"))
    targets = {}
    for row in rows:
        if len(row) < 5:
            continue
        acpt_no = str(row[0]).strip()
        if len(acpt_no) == 14 and acpt_no.isdigit() and str(row[2]).strip() == "META":
            targets[acpt_no] = str(row[4]).strip()

    if not targets:
        print("[SEEN] no processed disclosures")
        return

    creds = json.loads(os.environ["GOOGLE_CREDENTIALS_JSON"])
    gc = gspread.service_account_from_dict(creds)
    sh = gc.open_by_key(os.environ["GOOGLE_SHEET_ID"])
    ws = sh.worksheet(os.getenv("SEEN_SHEET_NAME", "seen"))
    existing = {x.strip() for x in ws.col_values(1) if x and x.strip().isdigit()}
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    new_rows = [[acpt, title, now] for acpt, title in targets.items() if acpt not in existing]
    if new_rows:
        ws.append_rows(new_rows, value_input_option="RAW")
    print(f"[SEEN] added={len(new_rows)} / already_seen={len(targets) - len(new_rows)}")


if __name__ == "__main__":
    main()
