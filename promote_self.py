#!/usr/bin/env python3
"""在任意 CodeBuddy 会话里执行本脚本即可把当前会话升级为 Superagent。

脚本会：
  1. 读取会话环境变量 CODEBUDDY_SESSION_ID / CLAUDE_SESSION_ID 确定当前对话；
  2. 若 superagent 协调服务未运行，自动拉起后台服务；
  3. 把当前对话绑定为 superagent，并输出 Superagent 职责说明。
"""
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from superagent.promote import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
