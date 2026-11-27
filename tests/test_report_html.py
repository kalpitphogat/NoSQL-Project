"""The HTML report is built from the same sections as the text report (no database needed)."""
from logetl import report


def sections():
    return [
        report._section("=== EXECUTION METADATA  (run 7) ===", [], [["Selected pipeline", "pig"],
                                                                   ["Runtime", "12.50 s"]]),
        report._section("Environment", ["item", "value"], [["cpu", "x<y"]], html_only=True),
        report._section("=== Q1 Daily Traffic Summary  (1 rows, scope global) ===",
                        ["log_date", "request_count"], [["1995-07-01", 3]],
                        after="... 5 more rows (use --full)"),
    ]


def test_html_is_self_contained_and_has_all_tables():
    page = report.to_html(sections(), "ETL report - run 7")
    assert page.startswith("<!DOCTYPE html>")
    assert "<script" not in page and "http" not in page
    assert page.count("<table>") == 3
    assert "Selected pipeline" in page and "12.50 s" in page
    assert "1995-07-01" in page and "5 more rows" in page


def test_html_escapes_values():
    page = report.to_html(sections(), "t")
    assert "x&lt;y" in page and "x<y" not in page


def test_text_skips_html_only_sections(capsys):
    report._text(sections())
    out = capsys.readouterr().out
    assert "Environment" not in out and "Selected pipeline" in out and "5 more rows" in out
