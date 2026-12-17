import os
import tempfile
import unittest
from pathlib import Path

from tgagent import utils
from tgagent.ui import esc, md_to_html, split_markdown, strip_html


class TestFormatting(unittest.TestCase):
    def test_esc(self):
        self.assertEqual(esc("<a&b>"), "&lt;a&amp;b&gt;")

    def test_md_basic(self):
        html = md_to_html("**bold** and `code` and [link](https://example.com/x?a=1&b=2)")
        self.assertIn("<b>bold</b>", html)
        self.assertIn("<code>code</code>", html)
        self.assertIn('<a href="https://example.com/x?a=1&amp;b=2">link</a>', html)

    def test_md_escapes_html(self):
        html = md_to_html("<script>alert(1)</script>")
        self.assertNotIn("<script>", html)
        self.assertIn("&lt;script&gt;", html)

    def test_md_heading(self):
        self.assertEqual(md_to_html("## Title"), "<b>Title</b>")

    def test_md_code_fence(self):
        md = "before\n```python\nx = 1 < 2\n```\nafter"
        html = md_to_html(md)
        self.assertIn("<pre><code>x = 1 &lt; 2</code></pre>", html)
        self.assertIn("before", html)
        self.assertIn("after", html)

    def test_strip_html(self):
        self.assertEqual(strip_html("<b>a</b> &amp; b"), "a & b")

    def test_split_short(self):
        self.assertEqual(split_markdown("hello", 3800), ["hello"])

    def test_split_long_plaintext(self):
        lines = [f"line {i} " + "x" * 50 for i in range(400)]
        md = "\n".join(lines)
        chunks = split_markdown(md, 3800)
        self.assertGreater(len(chunks), 1)
        for c in chunks:
            self.assertLessEqual(len(md_to_html(c)), 3800)
        self.assertEqual("\n".join(chunks), md)

    def test_split_code_fence_balanced(self):
        code = "\n".join(f"print({i})" for i in range(600))
        md = "intro\n```python\n" + code + "\n```\noutro"
        chunks = split_markdown(md, 3800)
        self.assertGreater(len(chunks), 1)
        for c in chunks:
            html = md_to_html(c)
            self.assertLessEqual(len(html), 3800)
            self.assertEqual(html.count("<pre><code>"), html.count("</code></pre>"))

    def test_split_huge_single_line(self):
        md = "a" * 20000
        chunks = split_markdown(md, 1000)
        self.assertGreater(len(chunks), 5)
        for c in chunks:
            self.assertLessEqual(len(md_to_html(c)), 1000)
        self.assertEqual("".join(chunks), md)


class TestUtils(unittest.TestCase):
    def test_human_size(self):
        self.assertEqual(utils.human_size(0), "0 B")
        self.assertEqual(utils.human_size(1536), "1.5 KB")
        self.assertEqual(utils.human_size(5 * 1024 * 1024), "5.0 MB")

    def test_sanitize_filename(self):
        self.assertEqual(utils.sanitize_filename("../../etc/passwd"), "passwd")
        s = utils.sanitize_filename("my report?.PNG")
        self.assertNotIn("/", s)
        self.assertTrue(s.endswith(".PNG"))
        self.assertEqual(utils.sanitize_filename("", "fallback"), "fallback")

    def test_slugify(self):
        self.assertEqual(utils.slugify("My Cool Project!!"), "my-cool-project")
        self.assertEqual(utils.slugify(None), "")

    def test_is_within(self):
        base = Path("/tmp/xx/ws")
        self.assertTrue(utils.is_within(base / "a" / "b.txt", base))
        self.assertFalse(utils.is_within(Path("/tmp/xx/ws2/a"), base))
        self.assertFalse(utils.is_within(Path("/tmp/xx/ws/../outside"), base))

    def test_outbox_scan_archive(self):
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            ob = ws / "outbox"
            ob.mkdir()
            (ob / "b.txt").write_text("b")
            (ob / "a.txt").write_text("a")
            (ob / ".hidden").write_text("h")
            (ob / "sub").mkdir()
            (ob / "sub" / "deep.txt").write_text("d")
            files = utils.scan_outbox(ws)
            self.assertEqual([f.name for f in files], ["a.txt", "b.txt"])
            moved = utils.archive_outbox(ws)
            self.assertEqual(moved, 2)
            self.assertEqual(utils.scan_outbox(ws), [])
            self.assertTrue((ob / ".hidden").exists())
            self.assertTrue((ob / "sub" / "deep.txt").exists())
            self.assertEqual(len(list((ob / ".cleared").rglob("a.txt"))), 1)

    def test_clear_workspace(self):
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            (ws / "uploads").mkdir()
            (ws / "uploads" / "a.txt").write_bytes(b"12345")
            (ws / "outbox").mkdir()
            (ws / "outbox" / "b.txt").write_bytes(b"67")
            (ws / "c.txt").write_text("x")
            count, total = utils.clear_workspace(ws)
            self.assertEqual(count, 3)
            self.assertEqual(total, 8)
            self.assertTrue(ws.is_dir())
            self.assertEqual(sorted(p.name for p in ws.iterdir()), ["outbox", "uploads"])
            self.assertEqual(list((ws / "uploads").iterdir()), [])
            self.assertEqual(list((ws / "outbox").iterdir()), [])
            c2, t2 = utils.count_workspace_files(ws)
            self.assertEqual((c2, t2), (0, 0))

    def test_list_workspace_files(self):
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td)
            (ws / "uploads").mkdir()
            (ws / "uploads" / "a.txt").write_text("a")
            (ws / ".hidden").mkdir()
            (ws / ".hidden" / "x.txt").write_text("x")
            (ws / ".dotfile").write_text("d")
            (ws / "outbox").mkdir()
            (ws / "outbox" / ".sent").mkdir()
            (ws / "outbox" / ".sent" / "old.txt").write_text("o")
            (ws / "outbox" / ".cleared").mkdir()
            (ws / "outbox" / ".cleared" / "old2.txt").write_text("o2")
            (ws / "outbox" / "new.txt").write_text("n")
            (ws / "__pycache__").mkdir()
            (ws / "__pycache__" / "x.pyc").write_bytes(b"x")
            (ws / "uploads" / "__pycache__").mkdir()
            (ws / "uploads" / "__pycache__" / "y.pyc").write_bytes(b"y")
            (ws / ".tmp_send").mkdir()
            (ws / ".tmp_send" / "big.part001").write_bytes(b"p")
            rels = [r for r, _ in utils.list_workspace_files(ws)]
            self.assertIn("uploads/a.txt", rels)
            self.assertIn(".dotfile", rels)
            self.assertIn(".hidden/x.txt", rels)
            self.assertIn("outbox/new.txt", rels)
            self.assertIn("outbox/.sent/old.txt", rels)
            self.assertIn("outbox/.cleared/old2.txt", rels)
            self.assertFalse(any("__pycache__" in r for r in rels))
            self.assertFalse(any(".tmp_send" in r for r in rels))

    def test_delete_cli_project(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "work"
            ws.mkdir()
            qh = root / ".qoder"
            proj = qh / "projects" / utils.encoded_project_dir(ws)
            (proj / "sessA").mkdir(parents=True)
            (proj / "sessA.jsonl").write_text("{}")
            (proj / "sessB.jsonl").write_text("{}")
            other = qh / "projects" / "-other"
            other.mkdir(parents=True)
            (other / "keep.jsonl").write_text("{}")
            removed = utils.delete_cli_project(qh, ws)
            self.assertGreaterEqual(removed, 3)
            self.assertFalse(proj.exists())
            self.assertTrue((other / "keep.jsonl").exists())

    def test_delete_cli_session(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "work"
            ws.mkdir()
            qh = root / ".qoder"
            enc = utils.encoded_project_dir(ws)
            self.assertEqual(enc, str(ws.resolve()).replace("/", "-"))
            proj = qh / "projects" / enc
            sid = "11111111-2222-3333-4444-555555555555"
            proj.mkdir(parents=True)
            (proj / f"{sid}.jsonl").write_text("{}")
            (proj / sid).mkdir()
            (proj / sid / "sub.jsonl").write_text("{}")
            other = qh / "projects" / "-some-other" / f"{sid}.jsonl"
            other.parent.mkdir(parents=True)
            other.write_text("{}")
            removed = utils.delete_cli_session(qh, ws, sid)
            self.assertGreaterEqual(removed, 2)
            self.assertFalse((proj / f"{sid}.jsonl").exists())
            self.assertFalse((proj / sid).exists())
            self.assertFalse(other.exists())


if __name__ == "__main__":
    unittest.main()
