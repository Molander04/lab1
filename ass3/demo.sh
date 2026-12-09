#!/bin/sh
# Open one interactive shell per client, with its start/attach command prefilled.
set -eu
cd "$(dirname "$0")"
session=ass3-demo
command -v tmux >/dev/null
if tmux has-session -t "=$session" 2>/dev/null; then
    exec tmux attach-session -t "=$session"
fi
pane=$(tmux new-session -d -P -F '#{pane_id}' -s "$session" -c "$PWD" -x 200 -y 60)
for i in 1 2 3 4 5 6 7 8; do
    if [ "$i" -gt 1 ]; then
        pane=$(tmux split-window -d -P -F '#{pane_id}' -t "$session" -c "$PWD")
        tmux select-layout -t "$session" tiled >/dev/null
    fi
    tmux select-pane -t "$pane" -T "node$i"
    tmux send-keys -t "$pane" -l "docker compose up -d node$i && docker compose attach node$i"
done
tmux set-window-option -t "$session" pane-border-status top
tmux set-window-option -t "$session" pane-border-format ' #{pane_title} '
tmux select-pane -t "$session:.0"
exec tmux attach-session -t "$session"
