package domainoutbox

import "context"

type Repository interface {
	ClaimDue(ctx context.Context, limit int) ([]*Event, error)
	MarkPublished(ctx context.Context, id int64, leaseToken string) error
	Release(ctx context.Context, id int64, leaseToken, lastError string, delaySeconds int) error
	RecoverExpired(ctx context.Context) error
}
