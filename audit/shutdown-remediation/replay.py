#!/usr/bin/env python3
"""Replay selected faults on private NATS servers configured with a five-second sync interval."""
import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('campaign', ROOT / 'audit/faults/campaign.py')
c = importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)


class FiveSecondServer(c.Server):
    def start(self):
        if 'sync_interval:' not in self.config:
            self.config = self.config.replace('jetstream {', 'jetstream { sync_interval: "5s",')
        (self.d / 'server.conf').write_text(self.config)
        super().start()


c.Server = FiveSecondServer
if __name__ == '__main__':
    raise SystemExit(c.main())
