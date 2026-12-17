# Run in the history launcher. Sample actual fdbserver age using Linux boot ticks.
server_age(){
  docker exec "$id" bash -ec '
    read -r uptime _ </proc/uptime
    awk -v up="$uptime" "{printf \"%.2f\\n\", up-\$22/100}" "/proc/$(cat /tmp/server.pid)/stat"'
}

survey(){
  for group in F R; do
    echo "SURVEY $group"
    restore "$group"
    start_servers "status minimal"
    docker exec "$pg" psql -U postgres -Atc "SELECT to_regclass('receipts')"
    if [[ $group == R ]]; then
      docker exec "$pg" psql -U postgres -Atc "SELECT count(*) FROM receipts"
    fi
    for target in 3 10 20 30 40 50 60 70; do
      sleep "$(awk -v age="$(server_age)" -v target="$target" 'BEGIN{print (target>age ? target-age : 0)}' )"
      echo "PROBE $group $(server_age)"
      docker exec "$id" fdbcli -C /tmp/fdb.cluster --timeout 8 --exec "status json"
      echo "ENDPROBE $(server_age)"
    done
    stop_servers
  done
  echo SURVEY_COMPLETE
}
