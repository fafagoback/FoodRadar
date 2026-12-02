import unittest,sys,threading,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"src"))
from live_pool_worker import execute
class LiveBarrierTests(unittest.TestCase):
    def test_idle_machine_waits_for_failed_task_and_takes_it(self):
        state={"pending":0,"running":1,"completed":0,"failed":0}
        calls=[];lock=threading.Lock()
        def claim(n):
            with lock:
                if not state["pending"]:return []
                state["pending"]=0;state["running"]=1;return [{"sid":"a"}]
        def pulse():
            with lock:return dict(state)
        def publish(seq,rows):
            with lock:state.update(running=0,completed=1)
            return len(rows)
        def release():
            time.sleep(.25)
            with lock:state.update(running=0,pending=1)
        t=threading.Thread(target=release);t.start()
        result=execute(expected=1,threads=1,claim=claim,pulse=pulse,process=lambda l:calls.append(l["sid"]) or "ok",publish=publish,retry=lambda l,e:None,batch_size=1,flush_seconds=.1)
        t.join();self.assertEqual(calls,["a"]);self.assertEqual(result["committed"],1)
    def test_terminal_failure_is_not_success(self):
        with self.assertRaisesRegex(RuntimeError,"Terminal task failures"):
            execute(expected=1,threads=1,claim=lambda n:[],pulse=lambda:{"failed":1},process=lambda l:None,publish=lambda s,r:0,retry=lambda l,e:None)
