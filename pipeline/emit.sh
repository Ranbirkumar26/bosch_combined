#!/bin/sh
# prints: dataset <TAB> file <TAB> original line number <TAB> line      (Vector cannot number lines itself)
# Function: print one log file, one line per log line, with extra columns in front. Arguments: dataset name, file path, maximum lines (0 = all).
emit() {
  # awk reads the file. It stops after the maximum, removes Windows line endings, and prints: dataset, file name, original line number, original text, separated by tabs. Vector reads this output (see vector.yaml, source "files").
  awk -v d="$1" -v f="$(basename "$2")" -v max="$3" 'max > 0 && NR > max { exit } { sub(/\r$/, ""); print d "\t" f "\t" NR "\t" $0 }' "$2"
}
# HDFS: the small LogHub sample file, all lines.
emit HDFS      /loghub/HDFS/HDFS_2k.log                0
# OpenStack: normal run 1, all lines.
emit OpenStack /data/openstack/openstack_normal1.log   0
# OpenStack: the run with injected failures, all lines.
emit OpenStack /data/openstack/openstack_abnormal.log  0
# OpenStack: normal run 2, all lines.
emit OpenStack /data/openstack/openstack_normal2.log   0
# BGL: the first 400,000 lines of the supercomputer log (the file is much larger).
emit BGL       /data/bgl/BGL.log                       400000
# Replace this script with a process that sleeps forever, so the Vector source stays "running" like a real collector. (Because of exec, this file is no longer being read.)
exec tail -f /dev/null    # stay up like a real collector
