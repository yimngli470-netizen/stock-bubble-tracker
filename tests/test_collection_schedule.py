from datetime import date, datetime, timedelta, timezone
import unittest
from unittest.mock import patch, MagicMock

import pandas as pd

from app import collector, worker
from app.collection_schedule import (in_premarket_window, market_collection_window,
                                     next_margin_check, parse_next_release, slow_source_job)
from app.market_monitor import input_record, monitor_snapshot


def utc(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


class CollectionScheduleTests(unittest.TestCase):
    def test_monday_targets_friday_not_sunday(self):
        before = market_collection_window(utc('2026-09-21T12:29:00'))
        self.assertEqual(before['target_date'], date(2026, 9, 17))
        due = market_collection_window(utc('2026-09-21T12:30:00'))
        self.assertEqual(due['target_date'], date(2026, 9, 18))
        self.assertEqual(due['next_collection_at'], utc('2026-09-22T12:30:00'))

    def test_holidays_and_weekends_do_not_collect(self):
        for now in (utc('2026-09-20T12:30:00'), utc('2026-09-07T12:30:00')):
            self.assertFalse(in_premarket_window(now))
        self.assertEqual(market_collection_window(utc('2026-09-07T12:30:00'))['next_collection_at'], utc('2026-09-08T12:30:00'))

    def test_dst_and_early_close(self):
        self.assertTrue(in_premarket_window(utc('2026-10-30T12:30:00')))
        self.assertFalse(in_premarket_window(utc('2026-11-02T12:30:00')))
        self.assertTrue(in_premarket_window(utc('2026-11-02T13:30:00')))
        self.assertEqual(market_collection_window(utc('2026-11-27T13:30:00'))['target_date'], date(2026, 11, 25))

    def test_no_intraday_or_after_close_refresh(self):
        for now in (utc('2026-09-21T12:29:00'), utc('2026-09-21T13:30:00'), utc('2026-09-21T22:00:00')):
            self.assertFalse(in_premarket_window(now))

    def test_cron_is_daily_not_every_thirty_minutes(self):
        now = utc('2026-09-20T10:00:00')
        scheduler = worker.build_scheduler(now)
        jobs = {job.id: job for job in scheduler.get_jobs()}
        self.assertEqual(set(jobs), {'market_premarket', 'market_retry_8_50', 'market_retry_9_10',
                                    'crypto_daily', 'crypto_retry', 'slow_source_calendar', 'health_and_email_retries'})
        self.assertEqual(jobs['market_premarket'].trigger.get_next_fire_time(None, now), utc('2026-09-21T12:30:00'))
        self.assertEqual(jobs['crypto_daily'].trigger.get_next_fire_time(None, now), utc('2026-09-21T00:30:00'))
        self.assertEqual(jobs['crypto_retry'].trigger.get_next_fire_time(None, now), utc('2026-09-21T01:30:00'))

    @patch('app.worker.collector.notify_crypto_signals')
    @patch('app.worker.dispatch_alerts')
    @patch('app.worker.record_worker_heartbeat')
    @patch('app.worker.run_market_feeds')
    @patch('app.worker.collector.run_crypto')
    @patch('app.worker.assess_market')
    def test_maintenance_never_downloads_or_assesses(self, assess, crypto, feeds, heartbeat, alerts, crypto_alerts):
        worker.maintenance_job()
        for mock in (heartbeat, alerts, crypto_alerts):
            mock.assert_called_once()
        for mock in (assess, crypto, feeds):
            mock.assert_not_called()

    @patch('app.worker.run_market_feeds')
    def test_holiday_callback_skips_even_if_cron_fires(self, feeds):
        worker.market_check_job(now=utc('2026-09-07T12:30:00'))
        feeds.assert_not_called()

    @patch('app.worker.pending_market_feeds', return_value=set())
    @patch('app.worker.run_market_feeds')
    def test_successful_feeds_are_not_retried(self, feeds, pending):
        worker.market_check_job(retry=True, now=utc('2026-09-21T12:50:00'))
        feeds.assert_not_called()

    @patch('app.worker.dispatch_alerts')
    @patch('app.worker.assess_market')
    @patch('app.worker.pending_market_feeds', return_value={'issuer_valuation'})
    @patch('app.worker.run_market_feeds')
    @patch('app.worker.legacy_market_job')
    def test_retry_only_downloads_failed_group(self, legacy, feeds, pending, assess, alerts):
        worker.market_check_job(retry=True, now=utc('2026-09-21T12:50:00'))
        feeds.assert_called_once_with({'issuer_valuation'})
        legacy.assert_not_called()

    @patch('app.worker.fetch_all')
    @patch('app.worker.collector.run_crypto')
    def test_crypto_retry_only_when_completed_candle_missing(self, collect, fetch):
        fetch.return_value = [{'asset': asset, 'date':date(2026, 9, 19)} for asset in collector.CRYPTO_ASSETS]
        worker.crypto_check_job(retry=True, now=utc('2026-09-20T01:30:00'))
        collect.assert_not_called()
        fetch.return_value[0]['date'] = date(2026, 9, 18)
        worker.crypto_check_job(retry=True, now=utc('2026-09-20T01:30:00'))
        collect.assert_called_once()

    def test_release_date_parser_and_month_rollover(self):
        self.assertEqual(parse_next_release('<a>Next Release Date: Sep 30, 2026</a>'), date(2026, 9, 30))
        with self.assertRaises(ValueError):
            parse_next_release('<p>Unavailable</p>')
        self.assertEqual(next_margin_check(date(2026, 12, 20)).date(), date(2027, 1, 15))

    @patch('app.collection_schedule.fetch_one')
    @patch('app.collection_schedule.collector.run_fundamentals')
    @patch('app.collection_schedule.next_fred_check')
    def test_not_due_means_no_source_or_calendar_request(self, calendar, collect, fetch):
        fetch.return_value = {'next_attempt_at':utc('2026-09-30T21:00:00')}
        slow_source_job('quarterly_macro', utc('2026-09-21T21:00:00'))
        calendar.assert_not_called()
        collect.assert_not_called()

    @patch('app.collection_schedule.get_conn')
    @patch('app.collection_schedule.fetch_one')
    @patch('app.collection_schedule.collector.run_margin_debt')
    def test_existing_prior_month_sleeps_until_next_month(self, collect, fetch, conn):
        fetch.side_effect = [None, {'date':date(2026, 8, 31)}]
        slow_source_job('margin_debt', utc('2026-09-21T21:00:00'))
        collect.assert_not_called()
        params = conn.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.execute.call_args.args[1]
        self.assertEqual(params[3].date(), date(2026, 10, 15))

    @patch('app.collection_schedule.get_conn')
    @patch('app.collection_schedule.fetch_one', return_value=None)
    @patch('app.collection_schedule.collector.run_fundamentals', return_value=False)
    def test_failed_macro_collection_retries_next_weekday(self, collect, fetch, conn):
        slow_source_job('quarterly_macro', utc('2026-09-18T21:00:00'))
        params = conn.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.execute.call_args.args[1]
        self.assertEqual(params[3].date(), date(2026, 9, 21))
        self.assertIsNotNone(params[4])

    @patch('app.collector.get_conn')
    @patch('app.collector.fetch_one', return_value={'date':date(2026, 9, 18), 'tga_billions':877028})
    @patch('app.collector.web.DataReader')
    def test_daily_liquidity_does_not_refetch_weekly_tga(self, reader, fetch, conn):
        reader.return_value = pd.DataFrame({'RRPONTSYD':[.5]}, index=pd.to_datetime(['2026-09-18']))
        self.assertTrue(collector.run_liquidity(refresh_tga=False))
        self.assertEqual([call.args[0] for call in reader.call_args_list], ['RRPONTSYD'])

    @patch('app.collector.get_conn')
    @patch('app.collector.fetch_one', return_value={'multiple_expansion_pct':6, 'margins_pct':13, 'credit_gap_pct':-8})
    @patch('app.collector.yf.Ticker')
    @patch('app.collector._multpl_series')
    @patch('app.collector.web.DataReader')
    def test_daily_fundamentals_do_not_fetch_quarterly_series(self, reader, cape, ticker, previous, conn):
        reader.return_value = pd.DataFrame({'DGS10':[4.5]}, index=pd.to_datetime(['2026-09-18']))
        ticker.return_value.info = {'trailingPE':25}
        cape.return_value = pd.Series([30.] * 361, index=pd.date_range('1996-09-01', periods=361, freq='MS'))
        self.assertTrue(collector.run_fundamentals(refresh_macro=False))
        self.assertEqual([call.args[0] for call in reader.call_args_list], ['DGS10'])
        params = conn.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.execute.call_args.args[1]
        self.assertEqual((params[2], params[5], params[6]), (6, 13, -8))

    def snapshot(self, now, assessed):
        values = {'spy_extension':5, 'qqq_extension':7, 'put_call5':.8, 'vix':20, 'vix_ratio':1,
                  'sp500_cape':28, 'sp500_forward_pe':18, 'sp500_trailing_pe':20}
        saved = [{'kind':kind, 'date':assessed, 'evaluated_at':now-timedelta(days=1)} for kind in ('overheat','valuation')]
        def rows(query):
            return saved if 'market_assessments' in query else []
        def inputs(sessions):
            return [input_record(key, value, assessed, None, 'test', '', sessions) for key, value in values.items()]
        with patch('app.market_monitor.fetch_all', side_effect=rows), patch('app.market_monitor.fetch_one', return_value={'checked_at':now, 'notifications_enabled':False}), patch('app.market_monitor.read_inputs', side_effect=inputs):
            return monitor_snapshot(now)

    def test_freshness_waits_for_next_scheduled_collection(self):
        for now in (utc('2026-09-18T22:00:00'), utc('2026-09-20T15:00:00'), utc('2026-09-21T12:29:00')):
            snapshot = self.snapshot(now, date(2026, 9, 17))
            self.assertEqual(snapshot['conditions'][0]['status'], 'normal')
            self.assertEqual(snapshot['as_of'], date(2026, 9, 17))
        late = self.snapshot(utc('2026-09-21T13:00:00'), date(2026, 9, 17))
        self.assertEqual(late['conditions'][0]['status'], 'insufficient_data')


if __name__ == '__main__':
    unittest.main()
