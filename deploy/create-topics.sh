#!/bin/sh
# Waits until $BROKERS brokers answer Metadata, then creates $TOPIC with
# $PARTITIONS partitions. CreateTopic places partitions over the brokers that
# are live at that moment (D11) and never moves them, so creating too early
# would pile every partition onto the first broker up.
set -eu

count_brokers() {
    # `mk topics` prints the BROKER table first, then a blank line.
    mk topics 2>/dev/null | sed -n '2,/^$/p' | grep -c . || true
}

tries=0
until [ "$(count_brokers)" -ge "$BROKERS" ]; do
    tries=$((tries + 1))
    if [ "$tries" -ge 120 ]; then
        echo "create-topics: fewer than $BROKERS brokers after 2 minutes" >&2
        exit 1
    fi
    sleep 1
done

mk create "$TOPIC" --partitions "$PARTITIONS" --if-not-exists
mk topics "$TOPIC"
