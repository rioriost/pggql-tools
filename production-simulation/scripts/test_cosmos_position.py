# SPDX-License-Identifier: MIT
import unittest
from unittest.mock import patch

import evidence
import route


class CosmosPositionTest(unittest.TestCase):
    def test_partial_page_and_out_of_order_commits(self):
        proof = {}
        with patch.object(route, "checkpoint", return_value=[100000, 14500]), \
                patch.object(route, "sql", return_value='{"batch":28,"mappingIndex":0,"consumed":4000,"pageLen":5000}') as sql:
            route.record_checkpoint(proof, dict(wave="drill-c", jobId="job"))
        self.assertNotIn("Continuation", sql.call_args.args[0])
        pos = proof["edgePosition"]
        self.assertEqual(pos["batch"], 28)
        self.assertEqual(proof["committed"][1], 14500)
        # Batch 29 is committed ahead of the saved cursor and skipped on replay.
        resume = dict(edgeBatches=687, skippedEdgeBatches=1)
        status = dict(lastEdgeBatch=716)
        evidence.verify_edge_position(pos, 14500, resume, status)
        evidence.verify_edge_position(dict(pos, consumed=5000), 14500, resume, status)
        for bad in (dict(batch=29), dict(consumed=5001), dict(consumed=True), dict(pageLen=0),
                    dict(mappingIndex=-1), dict(openContinuation="unexpected")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                evidence.verify_edge_position(dict(pos, **bad), 14500, resume, status)

    def test_no_cursor_query_for_other_drills(self):
        proof = {}
        with patch.object(route, "checkpoint", return_value=[1, 2]), patch.object(route, "sql") as sql:
            route.record_checkpoint(proof, dict(wave="drill-a", jobId="job"))
        sql.assert_not_called()
        self.assertEqual(proof, {"committed": [1, 2]})
