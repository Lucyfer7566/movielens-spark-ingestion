#!/bin/sh
set -eu

uid=${LOCAL_UID:-1000}
gid=${LOCAL_GID:-1000}
case "$uid:$gid" in
  *[!0-9:]*|:*|*:) echo "LOCAL_UID/LOCAL_GID must be numeric" >&2; exit 2 ;;
esac
[ "$uid" -gt 0 ] || { echo "The Spark job must not run as root" >&2; exit 2; }

if ! getent passwd "$uid" >/dev/null 2>&1; then
  group_name="bda501-g${gid}"
  if ! getent group "$gid" >/dev/null 2>&1; then
    groupadd --gid "$gid" "$group_name"
  fi
  user_name="bda501-u${uid}"
  if getent passwd "$user_name" >/dev/null 2>&1; then
    user_name="${user_name}-job"
  fi
  useradd --uid "$uid" --gid "$gid" --home-dir /tmp --no-create-home \
    --shell /usr/sbin/nologin "$user_name"
fi

export HOME=/tmp
exec setpriv --reuid="$uid" --regid="$gid" --clear-groups "$@"
