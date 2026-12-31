# PgBouncer, the one door every client goes through to reach the
# database. Its settings come from the node that declares this
# container, written out by the entrypoint; nothing is baked here.
FROM alpine:3.24

# The release the node's settings were written and checked against.
# Alpine's package decides the version, so a base that brought another
# one stops the build here rather than starting a pooler that reads the
# settings differently. 1.26 (through 1.26.2) accepts a `search_path` at
# sign-in and then loses it when it hands the connection out again, where
# 1.25 refuses it, so a client would write to the wrong schema unheard:
# https://github.com/pgbouncer/pgbouncer/issues/1633
RUN apk add --no-cache pgbouncer \
    && version="$(pgbouncer --version | head -n 1 | cut -d ' ' -f 2)" \
    && major="${version%%.*}" && rest="${version#*.}" && minor="${rest%%.*}" \
    && if [ "$major" -ne 1 ] || [ "$minor" -ne 25 ]; then \
         echo "pgbouncer $version is not 1.25, the release this pooler is set up for" >&2; exit 1; \
       fi

COPY entrypoint.sh /entrypoint.sh

# Not root (PgBouncer refuses to run as root), and the same user as the
# credential container: both only need the infra unit's shared group to
# reach the directory they share.
USER 999:999
ENTRYPOINT ["/bin/sh", "/entrypoint.sh"]
