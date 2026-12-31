# Carton SQL migrations

Applied automatically via `sqlx::migrate!` on controller Postgres startup.

## Rollback

Migrations are forward-only in production. To roll back a revision manually, run the `Rollback` comment at the top of that revision’s `.sql` file against a disposable database before relying on it in prod.