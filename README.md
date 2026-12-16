# DisclosureInformation-Kind split version

- scraper.py / main_raw.py: 공통 RAW 수집
- parse_common.py: 공통 파싱 유틸
- parse_rights_bonus.py: 유상증자 + 무상증자 통합 파서
- parse_bonds.py: 주식연계채권 전용 파서
- parse_bond_option.py: Put/Call 옵션 전용 파서

## 수집 방식

`scraper.py`는 KIND의 오늘자 RSS와 상세검색을 함께 조회합니다. RSS는 빠른 실시간 수집용이고, 상세검색은 RSS 누락과 실행 중단 기간을 보충하는 안전망입니다. 최근 실행 결과에는 두 원본의 건수와 실제 Google Sheet 추가 건수가 함께 출력됩니다.

GitHub Actions의 `KIND공시 - RAW + Parse`에서 `Run workflow`를 선택하면 누락 기간을 보충할 수 있습니다.

- `backfill_from`: 시작일, 예: `2026-09-12`
- `backfill_to`: 종료일, 예: `2026-12-17`
- `limit`: 한 번에 처리할 최대 공시 수. 처음에는 `100`~`200` 정도로 실행하고, 다음 실행에서 같은 기간을 다시 돌려도 `seen` 기준으로 중복을 건너뜁니다.

실행 로그에서 아래 항목을 확인합니다.

```text
[CHECK] RSS=... / 상세검색=... / 신규=... / 기존 seen=...
[DONE] ok=... / attempted=... / total_seen=...
```

`상세검색`은 0건인데 KIND 웹 상세검색에는 자료가 보이면 수집기 오류로 판단해야 합니다. `신규=0`은 정상적인 원본 조회 후 기존 `seen` 자료만 확인한 경우와 원본 장애를 구분하기 위해 GitHub Step Summary에도 남깁니다.
