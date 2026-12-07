import unittest
import os
import gzip
import tempfile

from unittest.mock import patch

import target_postgres


def _mock_record_to_csv_line(record):
    return record


class TestTargetPostgres(unittest.TestCase):

    def setUp(self):
        self.config = {}

    @patch('target_postgres.flush_streams')
    @patch('target_postgres.DbSync')
    def test_persist_lines_with_40_records_and_batch_size_of_20_expect_flushing_once(self,
                                                                                     dbsync_mock,
                                                                                     flush_streams_mock):
        self.config['batch_size_rows'] = 20
        self.config['flush_all_streams'] = True

        with open(f'{os.path.dirname(__file__)}/resources/logical-streams.json', 'r') as f:
            lines = f.readlines()

        instance = dbsync_mock.return_value
        instance.create_schema_if_not_exists.return_value = None
        instance.sync_table.return_value = None

        flush_streams_mock.return_value = '{"currently_syncing": null}'

        target_postgres.persist_lines(self.config, lines)

        flush_streams_mock.assert_called_once()


SCHEMA_LINE = ('{"type": "SCHEMA", "stream": "db-tbl", "key_properties": ["id"], '
               '"schema": {"type": "object", "properties": {"id": {"type": ["integer"]}}}}\n')


def _state_line(log_file, log_pos):
    return ('{"type": "STATE", "value": {"currently_syncing": null, "bookmarks": {"db-tbl": '
            '{"log_file": "%s", "log_pos": %d}}}}\n' % (log_file, log_pos))


def _record_line(row_id):
    return '{"type": "RECORD", "stream": "db-tbl", "record": {"id": %d}}\n' % row_id


class TestTargetPostgresState(unittest.TestCase):
    """The state emitted at the end of a run is the bookmark Meltano saves for the next run."""

    def setUp(self):
        self.config = {'batch_size_rows': 100000}

    @patch('target_postgres.emit_state')
    @patch('target_postgres.flush_streams')
    @patch('target_postgres.DbSync')
    def test_run_without_records_emits_latest_state(self, dbsync_mock, flush_streams_mock, emit_state_mock):
        # a LOG_BASED stream with no changes: the tap sends the starting bookmark, then the end of the binlog
        lines = [_state_line('mysql-bin-changelog.001029', 4),
                 SCHEMA_LINE,
                 _state_line('mysql-bin-changelog.001037', 67887025)]

        target_postgres.persist_lines(self.config, lines)

        flush_streams_mock.assert_not_called()
        emit_state_mock.assert_called_once()
        emitted = emit_state_mock.call_args[0][0]
        self.assertEqual(emitted['bookmarks']['db-tbl'],
                         {'log_file': 'mysql-bin-changelog.001037', 'log_pos': 67887025})

    @patch('target_postgres.emit_state')
    @patch('target_postgres.flush_streams')
    @patch('target_postgres.DbSync')
    def test_state_after_unflushed_records_is_not_taken_before_flush(self, dbsync_mock, flush_streams_mock,
                                                                     emit_state_mock):
        # records are waiting in the batch: a later STATE must not replace flushed_state before they are loaded
        lines = [_state_line('mysql-bin-changelog.001029', 4),
                 SCHEMA_LINE,
                 _record_line(1),
                 _state_line('mysql-bin-changelog.001037', 67887025)]
        flush_streams_mock.side_effect = lambda *args, **kwargs: args[4]  # flush returns the latest state

        target_postgres.persist_lines(self.config, lines)

        flush_streams_mock.assert_called_once()
        flushed_state_passed_in = flush_streams_mock.call_args[0][5]
        self.assertEqual(flushed_state_passed_in['bookmarks']['db-tbl']['log_file'], 'mysql-bin-changelog.001029')
        emitted = emit_state_mock.call_args[0][0]
        self.assertEqual(emitted['bookmarks']['db-tbl']['log_file'], 'mysql-bin-changelog.001037')

    @patch('target_postgres.emit_state')
    @patch('target_postgres.flush_streams')
    @patch('target_postgres.DbSync')
    def test_state_after_a_flushed_batch_is_taken(self, dbsync_mock, flush_streams_mock, emit_state_mock):
        # batch of 1 flushes at once, so the STATE that follows has nothing pending and is the one saved
        self.config['batch_size_rows'] = 1
        lines = [_state_line('mysql-bin-changelog.001029', 4),
                 SCHEMA_LINE,
                 _record_line(1),
                 _state_line('mysql-bin-changelog.001030', 10),
                 _state_line('mysql-bin-changelog.001037', 67887025)]

        def _flush(records_to_load, row_count, stream_to_sync, config, state, flushed_state, filter_streams=None):
            for stream in row_count:
                row_count[stream] = 0
            return state

        flush_streams_mock.side_effect = _flush

        target_postgres.persist_lines(self.config, lines)

        emitted = emit_state_mock.call_args[0][0]
        self.assertEqual(emitted['bookmarks']['db-tbl']['log_file'], 'mysql-bin-changelog.001037')
