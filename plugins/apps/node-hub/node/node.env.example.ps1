# Copy this file to node.env.ps1 and fill in the values from the hub UI.
# node.env.ps1 is read automatically by start-node.ps1.

$env:NODE_HUB_URL = "ws://nas:8088"
$env:NODE_HUB_TOKEN = "REPLACE_WITH_NODE_TOKEN"
$env:NODE_HUB_ID = "study-pc"
$env:NODE_HUB_NAME = "书房电脑"

# Path to the python.exe inside the QwenPaw virtual environment.
$env:QWENPAW_PYTHON = "C:\path\to\qwenpaw\.venv\Scripts\python.exe"

# Local QwenPaw (leave as-is unless you changed the port).
$env:QWENPAW_LOCAL_URL = "http://127.0.0.1:8088"
$env:QWENPAW_AGENT_ID = "default"

# Only set this if the local QwenPaw has web auth enabled.
# $env:QWENPAW_LOCAL_TOKEN = ""

# Automatically approve tool approvals raised on this machine.
# Leave unset for the safer default (approve by hand on this PC).
# $env:NODE_HUB_AUTO_APPROVE = "1"