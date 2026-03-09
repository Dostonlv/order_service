package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"gitlab.com/swiftorder/order_service/storage"
)

type outboxRepo struct{
	db *Pool
}

var _ storage.OutboxI = (*outboxRepo)(nil)

func NewOutboxRepo(db *Pool) storage.OutboxI {
	return &outboxRepo{db: db}
}

func (r *outboxRepo) Insert(ctx context.Context, tx pgx.Tx, event storage.OutboxEvent) error {
    _, err := tx.Exec(ctx,
        `INSERT INTO outbox (event_type, aggregate_id, payload)
         VALUES ($1, $2, $3)`,
        event.EventType, event.AggregateID, event.Payload,
    )
    return err
}

func (r *outboxRepo) GetUnpublished(ctx context.Context, limit int) ([]storage.OutboxEvent, error) {
    rows, err := r.db.Query(ctx,
        `SELECT id::text, event_type, aggregate_id, payload, created_at::text
         FROM outbox
         WHERE published = false
         ORDER BY created_at ASC
         LIMIT $1
         FOR UPDATE SKIP LOCKED`,
        limit,
    )
    if err != nil {
        return nil, err
    }
    defer rows.Close()

    var events []storage.OutboxEvent
    for rows.Next() {
        var e storage.OutboxEvent
        if err := rows.Scan(&e.ID, &e.EventType, &e.AggregateID, &e.Payload, &e.CreatedAt); err != nil {
            return nil, err
        }
        events = append(events, e)
    }
    return events, rows.Err()
}

func (r *outboxRepo) MarkPublished(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := r.db.Exec(ctx,
		`UPDATE outbox
         SET published = true, published_at = NOW()
         WHERE id::text = ANY($1)`,
		ids,
	)
	return err
}

func (r *outboxRepo) GetAndLock(ctx context.Context, tx pgx.Tx, limit int) ([]storage.OutboxEvent, error) {
	rows, err := tx.Query(ctx,
		`SELECT id::text, event_type, aggregate_id, payload, created_at::text
         FROM outbox
         WHERE published = false
         ORDER BY created_at ASC
         LIMIT $1
         FOR UPDATE SKIP LOCKED`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []storage.OutboxEvent
	for rows.Next() {
		var e storage.OutboxEvent
		if err := rows.Scan(&e.ID, &e.EventType, &e.AggregateID, &e.Payload, &e.CreatedAt); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func (r *outboxRepo) MarkPublishedTx(ctx context.Context, tx pgx.Tx, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx,
		`UPDATE outbox
         SET published = true, published_at = NOW()
         WHERE id::text = ANY($1)`,
		ids,
	)
	return err
}