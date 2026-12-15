from __future__ import annotations

import argparse
import logging
import logging.handlers
import sys

from telegram import Update

from .config import Config, load_config
from .db import Database
from .telegram_bot import build_application


def setup_logging(cfg: Config) -> None:
    level = getattr(logging, str(cfg.log_level).upper(), logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    root = logging.getLogger()
    root.setLevel(level)
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    root.addHandler(sh)
    try:
        cfg.state_dir.mkdir(parents=True, exist_ok=True)
        fh = logging.handlers.RotatingFileHandler(
            cfg.log_path, maxBytes=2_000_000, backupCount=3, encoding="utf-8"
        )
        fh.setFormatter(fmt)
        root.addHandler(fh)
    except OSError:
        pass
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("telegram.ext.updater").setLevel(logging.WARNING)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tgagent", description="Qoder CLI as a Telegram bot")
    parser.add_argument("--config", help="Path to config.json (default: $TGAGENT_HOME/config.json)")
    args = parser.parse_args(argv)

    cfg = load_config(args.config)
    setup_logging(cfg)
    logger = logging.getLogger("tgagent")
    cfg.state_dir.mkdir(parents=True, exist_ok=True)
    db = Database(cfg.db_path)
    app, runtime = build_application(cfg, db)

    async def _post_stop(application) -> None:
        # Runs inside the event loop (before PTB closes it): cancel topic tasks & CLI subprocesses.
        try:
            await runtime.mgr.shutdown()
        except Exception:
            logger.exception("shutdown cleanup failed")

    app.post_stop = _post_stop
    logger.info("tgagent starting (state=%s, workspaces=%s)", cfg.state_dir, cfg.workspace_root)
    try:
        app.run_polling(allowed_updates=[Update.MESSAGE, Update.CALLBACK_QUERY], drop_pending_updates=False)
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
