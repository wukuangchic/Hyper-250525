import gzip
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import hl_order
import trail_worker
from grid_economic_ledger import connect_db, ingest_audit, ledger_lock
from simple_hyper_log_maintenance import maintain, rotate


class PerformanceAndLogsTest(unittest.TestCase):
    def test_sdk_shared_client_preserves_dex_asset_ids_and_refresh(self):
        calls = []
        def post(info, url, payload):
            calls.append(payload)
            kind = payload['type']
            if kind == 'spotMeta':
                return {'tokens': [], 'universe': []}
            if kind == 'perpDexs':
                return [None, {'name': 'xyz'}, {'name': 'mkts'}]
            if kind == 'meta':
                name = {'': 'BTC', 'xyz': 'xyz:SKHY', 'mkts': 'mkts:USTECH'}[payload.get('dex', '')]
                return {'universe': [{'name': name, 'szDecimals': 3, 'maxLeverage': 10}]}
            if kind == 'userRole':
                return {'role': 'user'}
            if kind == 'clearinghouseState':
                return {'dex': payload.get('dex', ''), 'version': len(calls)}
            raise AssertionError(payload)
        wallet = Mock(address='signer')
        cache = {'grid_rows': [{'status': 'active', 'dex': dex} for dex in ['', 'xyz', 'mkts']]}
        with patch('hl_order.load_dotenv', return_value={'secret_key': 'dummy', 'account_address': 'account'}), \
             patch('eth_account.Account.from_key', return_value=wallet), \
             patch('hyperliquid.info.Info.post', post):
            first = trail_worker.build_worker_clients(cache, 'mainnet', 20, 'BTC')
            second = trail_worker.build_worker_clients(cache, 'mainnet', 20, 'xyz:SKHY')
            third = trail_worker.build_worker_clients(cache, 'mainnet', 20, 'mkts:USTECH')
            self.assertIs(first, second)
            self.assertIs(first, third)
            exchange = first[1]
            self.assertEqual(exchange.info.name_to_asset('BTC'), 0)
            self.assertEqual(exchange.info.name_to_asset('xyz:SKHY'), 110000)
            self.assertEqual(exchange.info.name_to_asset('mkts:USTECH'), 120000)
            self.assertEqual(sum(p['type'] == 'spotMeta' for p in calls), 1)
            info = first[0]
            before = info.user_state('account', 'xyz')
            self.assertEqual(info.user_state('account', 'xyz'), before)
            hl_order.clear_info_cache(info)
            self.assertNotEqual(info.user_state('account', 'xyz'), before)
            # A different timeout must get a separate client.
            other = trail_worker.build_worker_clients(cache, 'mainnet', 10, 'BTC')
            self.assertIsNot(first, other)

    def test_rotation_preserves_actions_and_new_offset_zero(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); (root / 'logs').mkdir()
            db = root / 'grid-economic-ledger.sqlite3'
            path = root / 'logs/trail-action-audit.jsonl'
            c = connect_db(db)
            records = [{'ts': i, 'action': 'grid_order_submit', 'oid': i, 'economic_chain_id': str(i)} for i in range(1, 5)]
            path.write_text(json.dumps(records[0]) + '\n')
            ingest_audit(c, path); c.commit()
            with path.open('a') as f:
                f.write(json.dumps(records[1]) + '\n')
            maintain(root, max_bytes=1)
            path.write_text(json.dumps(records[2]) + '\n')
            ingest_audit(c, path); c.commit()
            # Simulate crash between rename and recording the new generation.
            with path.open('a') as f:
                f.write(json.dumps(records[3]) + '\n')
            rotate(path)
            ingest_audit(c, path); c.commit()
            self.assertEqual(c.execute('select count(*) from actions').fetchone()[0], 4)
            self.assertEqual(c.execute('select count(*) from order_map').fetchone()[0], 4)
            self.assertEqual(ingest_audit(c, path), 0)
            archive = next((root / 'logs').glob('*.gz'))
            with gzip.open(archive, 'rt') as f:
                self.assertEqual(len(f.readlines()), 2)
            c.close()

    def test_incomplete_line_is_retried_and_rotation_defers(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); (root / 'logs').mkdir()
            db = root / 'grid-economic-ledger.sqlite3'
            path = root / 'logs/trail-action-audit.jsonl'
            c = connect_db(db)
            path.write_text('{"action":"test","ts":1}')
            self.assertEqual(ingest_audit(c, path), 0); c.commit()
            with self.assertRaises(RuntimeError):
                maintain(root, max_bytes=1)
            with path.open('a') as f:
                f.write('\n')
            self.assertEqual(ingest_audit(c, path), 1); c.commit()
            with ledger_lock(db):
                with self.assertRaises(BlockingIOError):
                    maintain(root, max_bytes=1)
            c.close()


if __name__ == '__main__':
    unittest.main()
