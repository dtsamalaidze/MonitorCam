#!/bin/sh
# Daily PostgreSQL backup — keeps last 7 days
while true; do
    FILE="/backups/backup_$(date +%Y%m%d_%H%M%S).sql"
    pg_dump -h db -U "$POSTGRES_USER" "$POSTGRES_DB" > "$FILE" && \
        echo "[backup] Created: $FILE" || \
        echo "[backup] FAILED"
    find /backups -name "*.sql" -mtime +7 -delete
    sleep 86400
done
