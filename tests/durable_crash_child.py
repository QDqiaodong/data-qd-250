"""崩溃子进程：打开已有状态目录，在发送回调里记录结果后直接退出进程。

模拟“把数据报交给本地出口之后、记下结果之前进程退出”：回调收到报文后，
把尝试编号与模拟的出口结果写到独立记录文件并 fsync，然后 os._exit，
跳过应用的一切清理（不 close、不刷新 Python 缓冲）。

用法: durable_crash_child.py <project_dir> <state_dir> <record_path> <accepted|rejected>
"""

import json
import os
import sys


def main():
    project_dir, state_dir, record_path, mode = sys.argv[1:5]
    sys.path.insert(0, project_dir)
    from egress import DurableEgress

    eg = DurableEgress(state_dir, {"A": 4, "B": 2, "C": 2})

    def send(flow, attempt_id, payload):
        record = {"flow": flow, "attempt_id": attempt_id,
                  "accepted": mode == "accepted",
                  "payload": payload.decode("ascii")}
        with open(record_path, "w", encoding="utf-8") as fh:
            json.dump(record, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os._exit(0)  # 模拟进程崩溃：跳过一切应用清理

    eg.send_next(send)
    os._exit(2)  # 回调应当已经退出进程；走到这里说明流程有误


if __name__ == "__main__":
    main()
