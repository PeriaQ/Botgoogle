#!/bin/bash
timeout 150 bash -c 'tail -n 0 -f /home/ubuntu/bot/bot.log | grep -m 1 "Trade opened"'
mv /home/ubuntu/bot/.env.bak /home/ubuntu/bot/.env
cd /home/ubuntu/bot && bash Start.sh restart
