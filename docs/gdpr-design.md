# GDPR-aware analytics design

This project demonstrates privacy-aware analytics design for event-based systems.

## Design choices

- Direct user identifiers are not stored in ClickHouse analytics tables.
- The stream consumer pseudonymizes `user_id` into `user_hash` before storage.
- Deletion requests are stored in `gdpr_deletion_requests`.
- dbt models exclude users listed in `gdpr_deletion_requests`.
- Chat content is not stored. Only message metadata such as length and language is stored.

## Limitations

This is a portfolio reference implementation, not legal advice and not a full production GDPR compliance framework.
