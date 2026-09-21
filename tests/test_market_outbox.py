"""Opt-in PostgreSQL integration tests. All SNS calls are mocked."""
from datetime import datetime, timedelta, timezone
import os
import unittest
from unittest.mock import patch
import uuid

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from app import db
from app.market_feeds import completed_sessions
from app.market_monitor import assess_market, dispatch_alerts, input_record


@unittest.skipUnless(os.getenv('RUN_DB_TESTS') == '1', 'Requires isolated database test permission')
class MarketOutboxTests(unittest.TestCase):
    def setUp(self):
        self.schema = 'test_market_' + uuid.uuid4().hex
        self.original_url = db.DATABASE_URL
        with psycopg.connect(self.original_url) as conn:
            conn.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(self.schema)))
        self.addCleanup(self.drop_schema)
        self.url_patch = patch.object(db, 'DATABASE_URL', make_conninfo(self.original_url, options=f'-csearch_path={self.schema}'))
        self.url_patch.start()
        self.addCleanup(self.url_patch.stop)
        db.init_tables()
        self.enabled = patch('app.market_monitor.notify.enabled', return_value=True)
        self.enabled.start()
        self.addCleanup(self.enabled.stop)
        self.publisher = patch('app.market_monitor.notify.publish_result', return_value={'accepted':True, 'message_id':'mock-id', 'error':None})
        self.publish = self.publisher.start()
        self.addCleanup(self.publisher.stop)
        self.sessions = completed_sessions()

    def drop_schema(self):
        with psycopg.connect(self.original_url) as conn:
            conn.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(self.schema)))

    def sql(self, query, params=()):
        with db.get_conn() as conn:
            conn.execute(query, params)
            conn.commit()

    def assess(self, day_index, high=True, missing=False):
        day = self.sessions[day_index]
        sessions = [session for session in self.sessions if session <= day]
        values = dict(spy_extension=12 if high else 5, qqq_extension=7, put_call5=.5 if high else .8,
                      vix=None if missing else 20, vix_ratio=1, sp500_cape=28, sp500_trailing_pe=20, sp500_forward_pe=18)
        inputs = [input_record(key, value, day, None, 'TEST ONLY', '', sessions) for key, value in values.items()]
        with patch('app.market_monitor.completed_sessions', return_value=sessions), patch('app.market_monitor.read_inputs', return_value=inputs):
            assess_market(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc))

    def test_distinct_sessions_dedup_and_missing_preserves_flag(self):
        self.assess(-5)
        self.assess(-5)
        self.assertEqual(db.fetch_all('SELECT * FROM market_alert_outbox'), [])
        self.assess(-4)
        self.assess(-4)
        self.assertEqual(len(db.fetch_all('SELECT * FROM market_alert_outbox')), 1)
        self.assess(-3, missing=True)
        self.assess(-2, high=False)
        self.assertTrue(db.fetch_one("SELECT active FROM market_risk_state WHERE kind='overheat'")['active'])
        self.assess(-1, high=False)
        self.assertFalse(db.fetch_one("SELECT active FROM market_risk_state WHERE kind='overheat'")['active'])
        dispatch_alerts()
        rows = db.fetch_all('SELECT status FROM market_alert_outbox ORDER BY id')
        self.assertEqual([row['status'] for row in rows], ['superseded', 'sent'])
        self.publish.assert_called_once()

    def test_failed_submission_retries_and_records_acceptance(self):
        self.assess(-2)
        self.assess(-1)
        self.publish.return_value = {'accepted':False, 'message_id':None, 'error':'test failure'}
        dispatch_alerts()
        row = db.fetch_one('SELECT * FROM market_alert_outbox')
        self.assertEqual((row['status'], row['attempts']), ('pending', 1))
        dispatch_alerts()
        self.publish.assert_called_once()
        self.sql("UPDATE market_alert_outbox SET next_attempt_at=NOW()-INTERVAL '1 minute'")
        self.publish.return_value = {'accepted':True, 'message_id':'mock-id', 'error':None}
        dispatch_alerts()
        row = db.fetch_one('SELECT * FROM market_alert_outbox')
        self.assertEqual((row['status'], row['attempts'], row['message_id']), ('sent', 2, 'mock-id'))
        dispatch_alerts()
        self.assertEqual(self.publish.call_count, 2)

    def test_lease_recovery_and_expiration(self):
        self.assess(-2)
        self.assess(-1)
        self.sql("UPDATE market_alert_outbox SET status='sending',claimed_at=NOW()-INTERVAL '11 minutes'")
        dispatch_alerts()
        self.publish.assert_called_once()
        self.sql("UPDATE market_alert_outbox SET status='pending',date=%s", (datetime.now(timezone.utc).date()-timedelta(days=5),))
        dispatch_alerts()
        self.assertEqual(db.fetch_one('SELECT status FROM market_alert_outbox')['status'], 'expired')
        self.publish.assert_called_once()


if __name__ == '__main__':
    unittest.main()
