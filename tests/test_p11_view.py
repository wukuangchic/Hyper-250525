import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from simple_hyper_server import load_recent_p11_pairs


def pair(n):
    return {
        "ts": 1700000000 + n,
        "action": "grid_p11_pair_enqueued",
        "coin": "xyz:TEST",
        "orders": [
            {"side": side, "price": str(100 + n), "size": "0.12",
             "p3_queue_seq": n * 2 + i, "economic_chain_id": f"{side}-{n}"}
            for i, side in enumerate(("buy", "sell"))
        ],
    }


class P11ViewTests(unittest.TestCase):
    def test_ledger_and_unsynced_audit_are_merged(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with sqlite3.connect(root / "grid-economic-ledger.sqlite3") as db:
                db.execute("CREATE TABLE actions (source_offset INTEGER PRIMARY KEY, ts INTEGER, action TEXT, payload_json TEXT)")
                for n in range(12):
                    event = pair(n)
                    db.execute("INSERT INTO actions VALUES (?, ?, ?, ?)",
                               (n, event["ts"], event["action"], json.dumps(event)))
            (root / "logs").mkdir()
            (root / "logs" / "trail-action-audit.jsonl").write_text(
                "\n".join([json.dumps(pair(11)), "invalid json", json.dumps(pair(12)),
                           json.dumps({"action": "grid_p11_promoted", "ts": 1700000013})]) + "\n",
                encoding="utf-8",
            )
            rows = load_recent_p11_pairs(10, root)
            self.assertEqual(len(rows), 10)
            self.assertEqual([r["buy_price"] for r in rows], [str(100 + n) for n in range(12, 2, -1)])
            self.assertEqual(rows[0]["sell_seq"], "25")
            self.assertEqual(rows[0]["sell_size"], "0.12")

    def test_empty_and_audit_only(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(load_recent_p11_pairs(10, root), [])
            (root / "logs").mkdir()
            (root / "logs" / "trail-action-audit.jsonl").write_text(json.dumps(pair(1)) + "\n")
            self.assertEqual(len(load_recent_p11_pairs(10, root)), 1)
            self.assertEqual(load_recent_p11_pairs(0, root), [])


if __name__ == "__main__":
    unittest.main()
