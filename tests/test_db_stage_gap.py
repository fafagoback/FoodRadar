"""Stage-17 historical gap repair must replay Raw in order, not drop prices."""
from __future__ import annotations
import os,sys,unittest
from pathlib import Path
from unittest.mock import MagicMock,patch
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/"src"),str(ROOT/"scripts")]
import db_stage_merge

def docs(flags):
    return [(f"Raw/{i:014d}/manifest.json",{"replay":flag},str(i)) for i,flag in enumerate(flags,1)]

class GapReplayTests(unittest.TestCase):
    @patch.object(db_stage_merge,"raw_manifest_should_replay",side_effect=lambda m,p,f:m["replay"])
    @patch.object(db_stage_merge,"restore_direct")
    @patch("pipeline.restore_history")
    def test_replays_only_missing_verified_batches(self, replay, restore, classify):
        old=MagicMock()
        old.meta={"latest_batch":"20261129201029"}
        new=MagicMock()
        new.meta={"latest_batch":"20261130070000"}
        restore.return_value=(new,"20261130070000",2)
        with patch.dict(os.environ,{"FOODRADAR_PERSIST_REPLAY_PROGRESS":"0"},clear=False):
            state,batch,prefix=db_stage_merge.replay_missing_raw_prefix(
                {"hf_folder":"Raw"},docs([True,True,True]),2,1,old)
            self.assertEqual(os.environ["FOODRADAR_PERSIST_REPLAY_PROGRESS"],"0")
            self.assertNotIn("FOODRADAR_REPLAY_ONE_BATCH",os.environ)
        self.assertIs(state,new)
        self.assertEqual(prefix,2)
        self.assertEqual(batch,"20261130070000")
        replay.assert_called_once_with({"hf_folder":"Raw"})
        old.close.assert_called_once()
        replay.return_value.close.assert_called_once()

    @patch.object(db_stage_merge,"raw_manifest_should_replay",side_effect=lambda m,p,f:m["replay"])
    @patch("pipeline.restore_history")
    def test_nonreplayable_manifest_is_not_backfilled(self,replay,classify):
        state=MagicMock()
        state.meta={"latest_batch":"20261129201029"}
        result=db_stage_merge.replay_missing_raw_prefix(
            {"hf_folder":"Raw"},docs([True,False,True]),2,1,state)
        self.assertIs(result[0],state)
        self.assertEqual(result[2],1)
        replay.assert_not_called()

    @patch.object(db_stage_merge,"raw_manifest_should_replay",side_effect=lambda m,p,f:m["replay"])
    @patch.object(db_stage_merge,"restore_direct",return_value=None)
    @patch("pipeline.restore_history")
    def test_rejects_missing_replay_progress(self,replay,restore,classify):
        old=MagicMock()
        old.meta={"latest_batch":"20261129201029"}
        with self.assertRaisesRegex(RuntimeError,"did not advance"):
            db_stage_merge.replay_missing_raw_prefix(
                {"hf_folder":"Raw"},docs([True,True,True]),2,1,old)

if __name__=="__main__":
    unittest.main()
