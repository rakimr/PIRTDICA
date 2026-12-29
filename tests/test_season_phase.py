"""Regression tests for playoff-aware projection layer.

Run with: python -m pytest tests/test_season_phase.py -v
or:       python tests/test_season_phase.py
"""
import os
import sys
import sqlite3
import tempfile
import unittest
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.season_phase import classify_game_date, is_playoff_window_active, is_preseason_window_active


class TestSeasonPhaseBoundaries(unittest.TestCase):
    """Verify the date heuristic correctly bins each calendar boundary."""

    def test_preseason_september(self):
        self.assertEqual(classify_game_date(date(2026, 9, 1)), 'PRESEASON')
        self.assertEqual(classify_game_date(date(2026, 9, 30)), 'PRESEASON')

    def test_preseason_early_october(self):
        self.assertEqual(classify_game_date(date(2026, 10, 1)), 'PRESEASON')
        self.assertEqual(classify_game_date(date(2026, 10, 19)), 'PRESEASON')
        self.assertEqual(classify_game_date(date(2026, 10, 20)), 'REGULAR')
        self.assertEqual(classify_game_date(date(2026, 10, 21)), 'REGULAR')

    def test_regular_season_starts_oct_22(self):
        self.assertEqual(classify_game_date(date(2026, 10, 22)), 'REGULAR')
        self.assertEqual(classify_game_date(date(2026, 11, 15)), 'REGULAR')
        self.assertEqual(classify_game_date(date(2026, 12, 25)), 'REGULAR')
        self.assertEqual(classify_game_date(date(2026, 1, 30)), 'REGULAR')

    def test_regular_season_ends_april_12(self):
        self.assertEqual(classify_game_date(date(2026, 4, 12)), 'REGULAR')

    def test_playoff_starts_april_13(self):
        self.assertEqual(classify_game_date(date(2026, 4, 13)), 'PLAYOFF')
        self.assertEqual(classify_game_date(date(2026, 4, 28)), 'PLAYOFF')

    def test_playoff_may_to_august(self):
        for m in (5, 6, 7, 8):
            self.assertEqual(
                classify_game_date(date(2026, m, 15)),
                'PLAYOFF',
                f'month {m} should be PLAYOFF',
            )

    def test_string_iso_input(self):
        self.assertEqual(classify_game_date('2026-04-12'), 'REGULAR')
        self.assertEqual(classify_game_date('2026-04-13'), 'PLAYOFF')
        self.assertEqual(classify_game_date('2026-09-15'), 'PRESEASON')

    def test_invalid_input_safe_default(self):
        self.assertEqual(classify_game_date(None), 'REGULAR')
        self.assertEqual(classify_game_date('not-a-date'), 'REGULAR')

    def test_window_helpers_accept_overrides(self):
        self.assertTrue(is_playoff_window_active(date(2026, 5, 1)))
        self.assertFalse(is_playoff_window_active(date(2026, 1, 1)))
        self.assertTrue(is_preseason_window_active(date(2026, 9, 15)))
        self.assertFalse(is_preseason_window_active(date(2026, 5, 1)))


class TestConfidenceWeightingFallback(unittest.TestCase):
    """Verify the playoff-weighted hit-rate gate behaves correctly."""

    def _eval(self, season_types, values, recommendation='OVER', line=10.0):
        import pandas as pd
        from analysis.player_value import _evaluate_prop_confidence

        df = pd.DataFrame({
            'player_name': ['Test Player'] * len(values),
            'game_date': [f'2026-04-{i:02d}' for i in range(1, len(values) + 1)],
            'pts': values,
            'reb': [0] * len(values),
            'ast': [0] * len(values),
            'stl': [0] * len(values),
            'blk': [0] * len(values),
            'season_type': season_types,
        })
        return _evaluate_prop_confidence(
            'Test Player', 'pts', line, sum(values) / len(values),
            df, recommendation=recommendation, slate_date="2026-04-20",
        )

    def test_under_three_playoff_games_falls_back_to_unweighted(self):
        season_types = ['REGULAR'] * 13 + ['PLAYOFF'] * 2
        values = [12] * 13 + [4, 5]
        result = self._eval(season_types, values, recommendation='OVER', line=10.0)
        self.assertFalse(result['playoff_weight_applied'])
        self.assertEqual(result['playoff_n'], 2)
        self.assertEqual(result['hit_rate'], result['hit_rate_unweighted'])

    def test_three_or_more_playoff_games_applies_weighting(self):
        season_types = ['REGULAR'] * 13 + ['PLAYOFF'] * 4
        values = [12] * 13 + [4, 5, 6, 7]
        result = self._eval(season_types, values, recommendation='OVER', line=10.0)
        self.assertTrue(result['playoff_weight_applied'])
        self.assertEqual(result['playoff_n'], 4)
        self.assertLess(result['hit_rate'], result['hit_rate_unweighted'])

    def test_both_weighted_and_unweighted_exposed(self):
        season_types = ['REGULAR'] * 13 + ['PLAYOFF'] * 4
        values = [12] * 13 + [4, 5, 6, 7]
        result = self._eval(season_types, values)
        for key in ('hit_rate', 'cv', 'last5_avg',
                    'hit_rate_unweighted', 'cv_unweighted', 'last5_avg_unweighted',
                    'playoff_n', 'playoff_weight_applied'):
            self.assertIn(key, result, f'missing key {key}')


class TestMigrationIdempotency(unittest.TestCase):
    """Verify the migration script is safe to run repeatedly."""

    def test_migration_is_idempotent_and_creates_index(self):
        from migrations.add_season_type import ensure_season_type_schema

        with tempfile.NamedTemporaryFile(suffix='.db', delete=False) as f:
            db_path = f.name
        try:
            conn = sqlite3.connect(db_path)
            conn.execute(
                "CREATE TABLE player_game_logs (player_name TEXT, game_date TEXT, pts REAL, min REAL)"
            )
            conn.execute(
                "INSERT INTO player_game_logs VALUES "
                "('A', '2026-04-15', 10, 25), "
                "('A', '2026-03-15', 12, 28), "
                "('B', '2026-05-02', 8, 22)"
            )
            conn.execute(
                "CREATE TABLE matchup_history (player_name TEXT, opponent TEXT, games_vs INTEGER)"
            )
            conn.execute("INSERT INTO matchup_history VALUES ('A', 'CLE', 2)")
            conn.commit()
            conn.close()

            r1 = ensure_season_type_schema(db_path=db_path)
            self.assertEqual(r1['player_game_logs'], 3)
            self.assertEqual(r1['matchup_history'], 1)

            r2 = ensure_season_type_schema(db_path=db_path)
            self.assertEqual(r2['player_game_logs'], 0)
            self.assertEqual(r2['matchup_history'], 0)

            conn = sqlite3.connect(db_path)
            phases = dict(conn.execute(
                "SELECT player_name || '|' || game_date, season_type FROM player_game_logs"
            ).fetchall())
            self.assertEqual(phases['A|2026-04-15'], 'PLAYOFF')
            self.assertEqual(phases['A|2026-03-15'], 'REGULAR')
            self.assertEqual(phases['B|2026-05-02'], 'PLAYOFF')

            indexes = [r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='player_game_logs'"
            ).fetchall()]
            self.assertIn('idx_pgl_player_phase_date', indexes)

            mh_count = conn.execute(
                "SELECT COUNT(*) FROM matchup_history WHERE season_type IS NULL OR season_type = ''"
            ).fetchone()[0]
            self.assertEqual(mh_count, 0)
            conn.close()
        finally:
            if os.path.exists(db_path):
                os.unlink(db_path)


class TestPlayoffArticleHelpers(unittest.TestCase):
    """End-to-end behavior of _get_recent_games, _get_matchup_history, and the
    briefing JSON: tag formatting, dual blocks, and conditional field inclusion.
    """

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()
        self.db_path = os.path.join(self.tmpdir, 'dfs_nba.db')
        self.cwd = os.getcwd()
        os.chdir(self.tmpdir)

        conn = sqlite3.connect(self.db_path)
        conn.execute("""
            CREATE TABLE player_game_logs (
                player_name TEXT, game_date TEXT, matchup TEXT,
                pts REAL, reb REAL, ast REAL, fp REAL, min REAL,
                stl REAL, blk REAL, fg3m REAL, season_type TEXT
            )
        """)
        rows = [
            ('LeBron James', '2026-04-25', 'LAL vs. BOS', 28, 9, 7, 50, 36, 1, 1, 3, 'PLAYOFF'),
            ('LeBron James', '2026-04-23', 'LAL @ BOS',   31, 8, 6, 51, 38, 0, 1, 4, 'PLAYOFF'),
            ('LeBron James', '2026-04-21', 'LAL vs. BOS', 25, 7, 5, 44, 35, 1, 0, 2, 'PLAYOFF'),
            ('LeBron James', '2026-03-15', 'LAL vs. PHX', 24, 6, 8, 43, 34, 1, 1, 2, 'REGULAR'),
            ('LeBron James', '2026-03-10', 'LAL @ DEN',   22, 7, 9, 42, 35, 0, 0, 1, 'REGULAR'),
        ]
        conn.executemany(
            "INSERT INTO player_game_logs(player_name, game_date, matchup, pts, reb, ast, fp, min, stl, blk, fg3m, season_type) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows
        )
        conn.execute("""
            CREATE TABLE matchup_history (
                player_name TEXT, opponent TEXT, games_vs INTEGER,
                vs_fppm REAL, vs_fp_avg REAL, season_fppm REAL, season_fp_avg REAL,
                fppm_diff REAL, fp_diff REAL, exposure REAL, shrinkage_weight REAL,
                matchup_score REAL, season_type TEXT
            )
        """)
        conn.executemany(
            "INSERT INTO matchup_history VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                ('LeBron James', 'BOS', 2, 1.30, 47.0, 1.20, 43.0, 0.10, 4.0, 0.2, 0.3, 0.03, 'REGULAR'),
                ('LeBron James', 'BOS', 3, 1.40, 48.3, 1.20, 43.0, 0.20, 5.3, 0.3, 0.4, 0.08, 'PLAYOFF'),
            ]
        )
        conn.commit()
        conn.close()

        import importlib
        import generate_article as ga
        importlib.reload(ga)
        self.ga = ga

    def tearDown(self):
        os.chdir(self.cwd)
        import shutil
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_recent_games_tagging(self):
        games = self.ga._get_recent_games('LeBron James', 'PTS', n=5, game_date='2026-05-01')
        self.assertEqual(len(games), 5)
        playoff = [g for g in games if g['phase'] == 'PLAYOFF']
        regular = [g for g in games if g['phase'] == 'REGULAR']
        self.assertEqual(len(playoff), 3)
        self.assertEqual(len(regular), 2)
        for g in playoff:
            self.assertTrue(g['matchup'].startswith('[PLAYOFF G'),
                            f"playoff matchup not tagged: {g['matchup']}")
        for g in regular:
            self.assertTrue(g['matchup'].startswith('[REG]'),
                            f"regular matchup not tagged: {g['matchup']}")
        playoff_nums = sorted(int(g['matchup'].split('[PLAYOFF G')[1].split(']')[0]) for g in playoff)
        self.assertEqual(playoff_nums, [1, 2, 3])

    def test_matchup_history_regular_only_in_regular_window(self):
        from utils import season_phase as sp
        original = sp.is_playoff_window_active
        try:
            sp.is_playoff_window_active = lambda d=None: False
            self.ga.is_playoff_window_active = lambda d=None: False
            mh = self.ga._get_matchup_history('LeBron James', 'BOS')
        finally:
            sp.is_playoff_window_active = original
            self.ga.is_playoff_window_active = original

        self.assertIsNotNone(mh)
        self.assertEqual(mh['games'], 2)
        self.assertAlmostEqual(mh['fp_diff'], 4.0, places=1)
        self.assertNotIn('series', mh,
                         "series block must NOT be emitted outside playoff window")

    def test_matchup_history_dual_blocks_in_playoff_window(self):
        from utils import season_phase as sp
        original = sp.is_playoff_window_active
        try:
            sp.is_playoff_window_active = lambda d=None: True
            self.ga.is_playoff_window_active = lambda d=None: True
            mh = self.ga._get_matchup_history('LeBron James', 'BOS')
        finally:
            sp.is_playoff_window_active = original
            self.ga.is_playoff_window_active = original

        self.assertIsNotNone(mh)
        self.assertEqual(mh['games'], 2)
        self.assertAlmostEqual(mh['fp_diff'], 4.0, places=1)
        self.assertIn('series', mh, "series block must be emitted in playoff window")
        s = mh['series']
        self.assertEqual(s['games'], 3)
        self.assertAlmostEqual(s['pts_avg'], 28.0, places=1)
        self.assertAlmostEqual(s['min_avg'], 36.3, places=1)

    def test_briefing_field_inclusion_conditional(self):
        from utils import season_phase as sp
        import pandas as pd

        props_df = pd.DataFrame([{
            'player': 'LeBron James', 'team': 'LAL', 'opponent': 'BOS',
            'stat': 'PTS', 'book_line': 24.5, 'projected_value': 28.0,
            'edge_pct': 14.3, 'call': 'OVER', 'composite_score': 7.0,
            'player_avg': 25.0, 'archetype': 'Workhorse',
            'last5_avg': 27.0, 'hit_rate': 0.65, 'cv': 0.18,
            'projected_min': 36, 'usage_boost_pct': 0,
            'team_implied_total': 115, 'opp_implied_total': 110,
            'dvp_value': 0.5, 'dva_value': 0.3, 'projection_factors': '',
        }])
        dfs_df = pd.DataFrame([{
            'player_name': 'LeBron James', 'team': 'LAL', 'salary': 9000,
            'projected_value': 48.5, 'value': 5.4, 'opponent': 'BOS',
            'implied_total': 115.0,
        }])

        original = sp.is_playoff_window_active
        try:
            sp.is_playoff_window_active = lambda d=None: True
            self.ga.is_playoff_window_active = lambda d=None: True
            briefing_p = self.ga._build_full_slate_briefing(props_df, dfs_df, game_date=date(2026, 5, 1))

            sp.is_playoff_window_active = lambda d=None: False
            self.ga.is_playoff_window_active = lambda d=None: False
            briefing_r = self.ga._build_full_slate_briefing(props_df, dfs_df, game_date=date(2026, 5, 1))
        finally:
            sp.is_playoff_window_active = original
            self.ga.is_playoff_window_active = original

        self.assertTrue(briefing_p.get('playoff_mode'))
        self.assertFalse(briefing_r.get('playoff_mode'))

        prop_p = briefing_p['prop_lines'][0]
        for k in ('hit_rate_unweighted', 'cv_unweighted', 'last5_avg_unweighted',
                  'playoff_n', 'playoff_weight_applied'):
            self.assertIn(k, prop_p, f"{k} missing in playoff-mode briefing")

        self.assertEqual(prop_p.get('playoff_games_count'), 3)
        self.assertIn('playoff_avg', prop_p)
        self.assertIn('playoff_game_log', prop_p)

        prop_r = briefing_r['prop_lines'][0]
        self.assertNotIn('playoff_games_count', prop_r,
                         "playoff_games_count must be omitted outside playoff window")
        self.assertNotIn('playoff_avg', prop_r,
                         "playoff_avg must be omitted outside playoff window")
        self.assertNotIn('series_avg_vs_opponent', prop_r,
                         "series_avg_vs_opponent must be omitted outside playoff window")

    def test_series_role_change_threshold(self):
        """Series role-change label must trigger at >=5 MPG (not 4)."""
        from utils import season_phase as sp
        import pandas as pd

        props_df = pd.DataFrame([{
            'player': 'LeBron James', 'team': 'LAL', 'opponent': 'BOS',
            'stat': 'PTS', 'book_line': 24.5, 'projected_value': 28.0,
            'edge_pct': 14.3, 'call': 'OVER', 'composite_score': 7.0,
            'player_avg': 25.0, 'archetype': 'Workhorse',
            'last5_avg': 27.0, 'hit_rate': 0.65, 'cv': 0.18,
            'projected_min': 36, 'usage_boost_pct': 0,
            'team_implied_total': 115, 'opp_implied_total': 110,
            'dvp_value': 0.5, 'dva_value': 0.3, 'projection_factors': '',
        }])
        dfs_df = pd.DataFrame([{
            'player_name': 'LeBron James', 'team': 'LAL', 'salary': 9000,
            'projected_value': 48.5, 'value': 5.4, 'opponent': 'BOS',
            'implied_total': 115.0,
        }])

        original_window = sp.is_playoff_window_active
        original_min_avg = self.ga._get_regular_season_min_avg
        try:
            sp.is_playoff_window_active = lambda d=None: True
            self.ga.is_playoff_window_active = lambda d=None: True

            self.ga._get_regular_season_min_avg = lambda p, game_date=None: 33.0
            briefing_stable = self.ga._build_full_slate_briefing(props_df, dfs_df, game_date=date(2026, 5, 1))

            self.ga._get_regular_season_min_avg = lambda p, game_date=None: 30.0
            briefing_expanded = self.ga._build_full_slate_briefing(props_df, dfs_df, game_date=date(2026, 5, 1))

            self.ga._get_regular_season_min_avg = lambda p, game_date=None: 42.0
            briefing_reduced = self.ga._build_full_slate_briefing(props_df, dfs_df, game_date=date(2026, 5, 1))

            self.ga._get_regular_season_min_avg = lambda p, game_date=None: 31.5
            briefing_just_under = self.ga._build_full_slate_briefing(props_df, dfs_df, game_date=date(2026, 5, 1))
        finally:
            sp.is_playoff_window_active = original_window
            self.ga.is_playoff_window_active = original_window
            self.ga._get_regular_season_min_avg = original_min_avg

        rc_stable = briefing_stable['prop_lines'][0].get('series_role_change')
        rc_expanded = briefing_expanded['prop_lines'][0].get('series_role_change')
        rc_reduced = briefing_reduced['prop_lines'][0].get('series_role_change')
        rc_just_under = briefing_just_under['prop_lines'][0].get('series_role_change')

        self.assertIsNotNone(rc_stable)
        self.assertEqual(rc_stable['label'], 'stable',
                         f"delta={rc_stable['delta']} should be stable (threshold ±5)")

        self.assertIsNotNone(rc_expanded)
        self.assertEqual(rc_expanded['label'], 'expanded',
                         f"delta={rc_expanded['delta']} >=5 should be expanded")

        self.assertIsNotNone(rc_reduced)
        self.assertEqual(rc_reduced['label'], 'reduced',
                         f"delta={rc_reduced['delta']} <=-5 should be reduced")

        self.assertIsNotNone(rc_just_under)
        self.assertEqual(rc_just_under['label'], 'stable',
                         f"delta={rc_just_under['delta']} (<5) must NOT be expanded "
                         "— old ±4 threshold would have flagged this")


if __name__ == '__main__':
    unittest.main(verbosity=2)
