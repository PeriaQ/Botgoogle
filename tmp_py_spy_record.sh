#!/bin/bash
pid=$(ps aux | awk '/[t]rading_bot_v9/{print $2}')
sudo /usr/local/bin/py-spy record --pid $pid -o /tmp/profile.svg -d 10
