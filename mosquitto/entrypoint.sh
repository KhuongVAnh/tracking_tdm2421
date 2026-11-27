#!/bin/sh
set -eu

MQTT_USER="${MQTT_USER:-pilot}"
MQTT_PASS="${MQTT_PASS:-pilot123}"

mkdir -p /mosquitto/config /mosquitto/data /mosquitto/log

# Regenerate password file on boot from environment variables so .env changes apply cleanly.
umask 077
mosquitto_passwd -b -c /mosquitto/config/passwd "$MQTT_USER" "$MQTT_PASS"
chown -R mosquitto:mosquitto /mosquitto/config/passwd /mosquitto/data /mosquitto/log
chmod 0700 /mosquitto/config/passwd

exec /usr/sbin/mosquitto -c /mosquitto/config/mosquitto.conf
