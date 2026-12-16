import json
import tempfile
import unittest
from pathlib import Path

from tgagent.config import Config
from tgagent.models import load_catalog, load_effort_info, model_label


class TestModels(unittest.TestCase):
    def _cfg(self, td: str, **kw) -> Config:
        return Config(bot_token="t", allowed_user_ids={1}, state_dir=Path(td) / "state",
                      qoder_home=Path(td) / "qoder", **kw)

    def _write_settings(self, td: str) -> None:
        qh = Path(td) / "qoder"
        qh.mkdir(exist_ok=True)
        (qh / "settings.json").write_text(json.dumps({
            "providers": {
                "qoder-custom-abc": {
                    "models": [
                        {"model": "deepseek-flash", "displayName": "Official deepseek flash"},
                        {"model": "other", "displayName": "Other Model"},
                    ]
                }
            }
        }))

    def test_from_settings(self):
        with tempfile.TemporaryDirectory() as td:
            self._write_settings(td)
            cat = load_catalog(self._cfg(td))
            ids = [e.id for e in cat]
            self.assertEqual(ids, ["qoder-custom-abc/deepseek-flash", "qoder-custom-abc/other"])
            self.assertNotIn(None, ids)
            self.assertEqual(model_label(cat, "qoder-custom-abc/other"), "Other Model")
            self.assertEqual(model_label(cat, "unknown/x"), "x")
            self.assertEqual(model_label(cat, None), "CLI default")

    def test_override(self):
        with tempfile.TemporaryDirectory() as td:
            self._write_settings(td)
            cat = load_catalog(self._cfg(td, models=[{"id": "fast", "label": "Fast"}, "auto"]))
            self.assertEqual([e.id for e in cat], ["fast", "auto"])
            self.assertEqual(cat[0].label, "Fast")
            self.assertEqual(cat[1].label, "auto")

    def test_default_model_appended(self):
        with tempfile.TemporaryDirectory() as td:
            self._write_settings(td)
            # known model: not duplicated, keeps discovered label
            cat = load_catalog(self._cfg(td, default_model="qoder-custom-abc/deepseek-flash"))
            self.assertEqual([e.id for e in cat],
                             ["qoder-custom-abc/deepseek-flash", "qoder-custom-abc/other"])
            self.assertEqual(cat[0].label, "Official deepseek flash")
            # unknown model: appended with short label
            cat2 = load_catalog(self._cfg(td, default_model="auto"))
            self.assertEqual(cat2[-1].id, "auto")
            self.assertEqual(cat2[-1].label, "auto")

    def test_efforts_from_capabilities(self):
        with tempfile.TemporaryDirectory() as td:
            qh = Path(td) / "qoder"
            qh.mkdir()
            (qh / "settings.json").write_text(json.dumps({
                "model": {"name": "pidA/mA"},
                "providers": {
                    "pidA": {"models": [{
                        "model": "mA", "displayName": "Model A",
                        "capabilities": {"thinking": {"supportedEffortLevels": ["low", "high", "max"]}},
                    }]},
                    "pidB": {"models": [{"model": "mB", "displayName": "Model B"}]},
                },
            }))
            cfg = self._cfg(td)
            cat = load_catalog(cfg)
            by_id = {e.id: e for e in cat}
            self.assertEqual(by_id["pidA/mA"].efforts, ("low", "high", "max"))
            self.assertIsNone(by_id["pidB/mB"].efforts)

            # explicit override still picks up capabilities by id
            cat2 = load_catalog(self._cfg(td, models=["pidA/mA"]))
            self.assertEqual(cat2[0].efforts, ("low", "high", "max"))

            caps, default = load_effort_info(cfg)
            self.assertEqual(caps.get("pidA/mA"), ("low", "high", "max"))
            self.assertEqual(default, "pidA/mA")

    def test_missing_settings(self):
        with tempfile.TemporaryDirectory() as td:
            self.assertEqual(load_catalog(self._cfg(td)), [])
            self.assertEqual(load_catalog(self._cfg(td, default_model="auto"))[0].id, "auto")


if __name__ == "__main__":
    unittest.main()
