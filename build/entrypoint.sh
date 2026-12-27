#!/bin/bash

# ---- common setup for all roles ----
echo "Starting container, role command: $*"

# shell safety option
set -e

# start ssh service
sudo service ssh start

# ---- hand off to role-specific command ----
exec "$@"