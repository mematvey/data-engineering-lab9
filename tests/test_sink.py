import io
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa

import sink
from setup_iceberg import answers_schema


def message(vacancy_id):
    return SimpleNamespace(value={
        "vacancy_id": vacancy_id,
        "grade": "middle",
        "work_format": "офис",
        "model": "regex-rules-v2",
        "answered_at": "2026-12-13T21:00:00+03:00",
    })


class SinkTest(unittest.TestCase):
    def run_sink(self, existing, received, append_error=None):
        table = Mock()
        table.scan.return_value.to_arrow.return_value = pa.table({
            "vacancy_id": pa.array(existing, type=pa.int32()),
        })
        table.schema.return_value = answers_schema()
        table.append.side_effect = append_error
        consumer = Mock()
        consumer.poll.return_value = {0: [message(vacancy_id) for vacancy_id in received]}
        events = Mock()
        events.attach_mock(table.append, "append")
        events.attach_mock(consumer.commit, "commit")
        self.addCleanup(consumer.close.assert_called_once)
        self.addCleanup(table.append.assert_called_once)
        progress = Mock()
        stack = (
            patch("sys.argv", ["sink.py", "--expected", "2", "--idle", "0"]),
            patch.object(sink, "catalog", return_value=Mock(load_table=Mock(return_value=table))),
            patch.object(sink, "make_consumer", return_value=consumer),
            patch.object(sink, "progress_writer", return_value=(io.StringIO(), progress)),
            patch("builtins.print"),
        )

        for context in stack:
            self.enterContext(context)

        return table, consumer, events, progress

    def test_append_failure_leaves_offsets_uncommitted(self):
        _, consumer, _, progress = self.run_sink([], [1, 2], OSError("Iceberg"))

        with self.assertRaisesRegex(OSError, "Iceberg"):
            sink.main()
        consumer.commit.assert_not_called()
        progress.writerow.assert_not_called()

    def test_replay_deduplicates_before_commit(self):
        table, consumer, events, progress = self.run_sink([1], [1] * 8 + [2, 2])
        self.assertEqual(sink.main(), 0)
        self.assertEqual(table.append.call_args.args[0]["vacancy_id"].to_pylist(), [2])
        self.assertEqual([call[0] for call in events.mock_calls], ["append", "commit"])
        consumer.commit.assert_called_once()
        self.assertEqual(progress.writerow.call_args.args[0][1:], [2, 9])
