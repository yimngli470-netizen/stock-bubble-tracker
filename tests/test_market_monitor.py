from datetime import date, datetime, timezone
import unittest
from unittest.mock import Mock, patch

from requests import ConnectionError

from app import notify
from app.market_feeds import (CAPE_BACKUP_URL, CAPE_URL, collect_cape, completed_sessions,
                              parse_backup_cape, parse_daily_cape, parse_issuer_valuation,
                              collect_options, save_observations)
from app.market_monitor import confirmed_transition, evaluate_conditions, input_record


class MarketMonitorTests(unittest.TestCase):
    def setUp(self):
        self.sessions = [date(2026, 9, n) for n in (10, 11, 14, 15, 16, 17, 18)]

    def inputs(self, **values):
        defaults = dict(spy_extension=5, qqq_extension=7, put_call5=.8, vix=20, vix_ratio=1,
                        sp500_forward_pe=18, sp500_trailing_pe=20, sp500_cape=28)
        defaults.update(values)
        return [input_record(key, value, self.sessions[-1], None, 'Test', '', self.sessions)
                for key, value in defaults.items()]

    def test_issuer_dates_and_exact_section(self):
        html = '<h2>Fund Characteristics</h2><table><tr><td>Price/Earnings</td><td>99</td></tr></table>'
        html += '<h2>Index Characteristics as of Sep 17 2026</h2><table><tr><td>Price/Earnings</td><td>24.83</td></tr><tr><td>Price/Earnings Ratio FY1</td><td>21.08</td></tr></table>'
        observed, values = parse_issuer_valuation(html)
        self.assertEqual(observed, date(2026, 9, 17))
        self.assertEqual(values, dict(sp500_trailing_pe=24.83, sp500_forward_pe=21.08))

    def test_issuer_missing_or_moved_rejected(self):
        for html in ('<h2>Index Characteristics</h2>', '<h2>Index Characteristics as of Sep 17 2026</h2><h2>Other</h2><table></table>', '<h2>Index Characteristics as of Sep 17 2026</h2><table></table>'):
            with self.assertRaises(ValueError):
                parse_issuer_valuation(html)

    def test_cape_preserves_actual_day(self):
        observed, value = parse_daily_cape('<table><tr><td>Sep 1, 2026</td><td>40.1</td></tr><tr><td>Sep 18, 2026</td><td>40.94</td></tr></table>')
        self.assertEqual(observed, date(2026, 9, 18))
        self.assertEqual(value, 40.94)

    def test_missing_cape_rejected(self):
        with self.assertRaises(ValueError):
            parse_daily_cape('<table><tr><td>Undated</td><td>40</td></tr></table>')

    def test_backup_reads_only_explicit_dated_cape(self):
        html = '<h1>Updated Dec 13, 2026</h1><p>The S&amp;P 500 CAPE is 36.5 as of Dec 11, 2026. Other figures follow.</p>'
        self.assertEqual(parse_backup_cape(html), (date(2026, 12, 11), 36.5))
        for bad in ('<p>Updated Dec 11, 2026. CAPE today 36.5</p>', html.replace('36.5', '0'),
                    html.replace('CAPE', 'P/E'), html.replace('36.5', 'nan')):
            with self.assertRaises(ValueError):
                parse_backup_cape(bad)

    @patch('app.market_feeds.save_observations')
    @patch('app.market_feeds.requests.get')
    def test_cape_backup_only_on_failure_or_expired_data(self, fetch, save):
        now = datetime(2026, 12, 13, 9, tzinfo=timezone.utc)
        good = '<table><tr><td>Dec 9, 2026</td><td>36.8</td></tr></table>'
        backup = '<p>The S&amp;P 500 CAPE is 36.5 as of Dec 11, 2026.</p>'
        fetch.return_value = Mock(text=good)
        self.assertEqual(collect_cape(now), date(2026, 12, 9))
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(save.call_args.args[3], CAPE_URL)
        for failure in [ConnectionError(), Mock(text=good.replace('Dec 9', 'Dec 8')), Mock(text='moved')]:
            save.reset_mock()
            fetch.side_effect = [failure, Mock(text=backup)]
            self.assertEqual(collect_cape(now), date(2026, 12, 11))
            save.assert_called_once_with({'sp500_cape':36.5}, date(2026, 12, 11),
                                         'BuyHoldTime as-recorded CAPE (backup)', CAPE_BACKUP_URL, now)

    @patch('app.market_feeds.save_observations')
    @patch('app.market_feeds.requests.get')
    def test_invalid_backup_cannot_create_freshness(self, fetch, save):
        now = datetime(2026, 12, 13, 9, tzinfo=timezone.utc)
        for day in ('Dec 8', 'Dec 12', 'Dec 14'):
            fetch.side_effect = [ConnectionError(), Mock(text=f'<p>The S&amp;P 500 CAPE is 36.5 as of {day}, 2026.</p>')]
            with self.assertRaisesRegex(ValueError, 'Neither CAPE source'):
                collect_cape(now)
        save.assert_not_called()

    def test_calendar_holiday_and_partial_session(self):
        self.assertEqual(completed_sessions(datetime(2026, 9, 7, 22, tzinfo=timezone.utc))[-1], date(2026, 9, 4))
        self.assertEqual(completed_sessions(datetime(2026, 9, 18, 20, 19, tzinfo=timezone.utc))[-1], date(2026, 9, 17))
        self.assertEqual(completed_sessions(datetime(2026, 9, 18, 20, 20, tzinfo=timezone.utc))[-1], date(2026, 9, 18))

    def test_calendar_early_close(self):
        self.assertEqual(completed_sessions(datetime(2026, 11, 27, 18, 19, tzinfo=timezone.utc))[-1], date(2026, 11, 25))
        self.assertEqual(completed_sessions(datetime(2026, 11, 27, 18, 20, tzinfo=timezone.utc))[-1], date(2026, 11, 27))

    def test_freshness_is_sessions_not_weekends(self):
        row = input_record('sp500_cape', 40, date(2026, 9, 16), None, '', '', self.sessions)
        self.assertEqual(row['quality'], 'current')
        row = input_record('spy_extension', 15, date(2026, 9, 17), None, '', '', self.sessions)
        self.assertEqual(row['quality'], 'stale')

    def test_missing_nonfinite_future_rejected(self):
        for value in (None, float('nan'), float('inf'), True, '20'):
            row = input_record('vix', value, self.sessions[-1], None, '', '', self.sessions)
            self.assertEqual(row['quality'], 'missing')
            self.assertIsNone(row['value'])
        row = input_record('vix', 20, date(2026, 9, 19), None, '', '', self.sessions)
        self.assertEqual(row['quality'], 'future_dated')

    def test_no_partial_normal_or_alert(self):
        for values in (dict(), dict(spy_extension=15, put_call5=.5)):
            self.assertEqual(evaluate_conditions('overheat', self.inputs(vix=None, **values))['raw_state'], 'insufficient_data')

    def test_overheat_boundary_and_confluence(self):
        for values, expected in (({}, 'normal'), ({'spy_extension':10}, 'watch'), ({'spy_extension':10, 'put_call5':.55}, 'high'), ({'qqq_extension':15, 'vix':13, 'vix_ratio':.85}, 'high'), ({'qqq_extension':14.99, 'vix':13, 'vix_ratio':.85}, 'watch')):
            self.assertEqual(evaluate_conditions('overheat', self.inputs(**values))['raw_state'], expected)

    def test_valuation_independent_confluence(self):
        for values, expected in (({'sp500_cape':40}, 'watch'), ({'sp500_cape':35, 'sp500_forward_pe':22}, 'high'), ({'sp500_forward_pe':25, 'sp500_trailing_pe':30}, 'high')):
            self.assertEqual(evaluate_conditions('valuation', self.inputs(**values))['raw_state'], expected)
        self.assertEqual(evaluate_conditions('overheat', self.inputs(sp500_cape=40, sp500_forward_pe=26))['raw_state'], 'normal')

    def test_confirmation_and_clearing(self):
        self.assertFalse(confirmed_transition(False, 'high', None))
        self.assertFalse(confirmed_transition(False, 'high', 'normal'))
        self.assertTrue(confirmed_transition(False, 'high', 'high'))
        self.assertTrue(confirmed_transition(True, 'insufficient_data', 'normal'))
        self.assertTrue(confirmed_transition(True, 'normal', 'insufficient_data'))
        self.assertFalse(confirmed_transition(True, 'watch', 'normal'))

    @patch('app.market_feeds.save_observations')
    @patch('app.market_feeds._fetch_put_call_ratios')
    def test_options_requires_consecutive_dates(self, fetch, save):
        fetch.side_effect = [(1, .5)] * 5 + [None]
        day = collect_options(datetime(2026, 9, 19, tzinfo=timezone.utc))
        self.assertEqual(day, date(2026, 9, 17))
        self.assertEqual(save.call_args.args[0], {'put_call5': .5})
        fetch.side_effect = [(1, .5), (1, .5), None, (1, .5), (1, .5), (1, .5)]
        with self.assertRaises(ValueError):
            collect_options(datetime(2026, 9, 19, tzinfo=timezone.utc))

    def test_invalid_observation_not_saved(self):
        now = datetime(2026, 9, 19, tzinfo=timezone.utc)
        for value, day in ((float('nan'), date(2026, 9, 18)), (40, date(2026, 9, 20))):
            with self.assertRaises(ValueError):
                save_observations({'test': value}, day, '', '', now)

    @patch('app.notify.TOPIC_ARN', '')
    def test_disabled_notification_is_not_sent(self):
        self.assertFalse(notify.publish('test', 'test'))

    @patch('app.notify.TOPIC_ARN', 'test-topic')
    @patch('app.notify._client')
    def test_sns_acceptance_retains_message_id(self, client):
        client.return_value.publish.return_value = {'MessageId': 'test-message'}
        result = notify.publish_result('test', 'test')
        self.assertTrue(result['accepted'])
        self.assertEqual(result['message_id'], 'test-message')


if __name__ == '__main__':
    unittest.main()
