import unittest

from bs4 import BeautifulSoup

import scraper


class DetailSearchParserTests(unittest.TestCase):
    def test_extracts_kind_detail_row(self):
        row = BeautifulSoup(
            """
            <tr>
              <td>1</td><td>2026-12-16 17:20</td>
              <td>회사</td>
              <td><a href='#viewer' onclick=\"openDisclsViewer('20261216001832','')\"
                 title='유상증자결정(제3자배정)'>유상증자결정(제3자배정)</a></td>
              <td>회사</td>
            </tr>
            """,
            "html.parser",
        ).find("tr")

        target = scraper._detail_target_from_row(row)

        self.assertIsNotNone(target)
        self.assertEqual(target.acpt_no, "20261216001832")
        self.assertEqual(target.title, "유상증자결정(제3자배정)")

    def test_date_range_accepts_explicit_dates(self):
        self.assertEqual(scraper._date_text("2026.12.7"), "2026-12-07")

    def test_date_range_rejects_partial_override(self):
        original_from, original_to = scraper.DETAIL_FROM, scraper.DETAIL_TO
        try:
            scraper.DETAIL_FROM = "2026-12-01"
            scraper.DETAIL_TO = ""
            with self.assertRaises(ValueError):
                scraper.detail_date_range()
        finally:
            scraper.DETAIL_FROM, scraper.DETAIL_TO = original_from, original_to


if __name__ == "__main__":
    unittest.main()
