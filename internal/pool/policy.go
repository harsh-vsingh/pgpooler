package pool

type Mode uint8

const (
	SessionPooling Mode = iota
	TransactionPooling
)

type ReleaseContext struct {
	SessionClosed     bool
	ReadyForQuery     bool
	TransactionStatus byte
	Closing           bool
	Opaque            bool
}

type Policy interface {
	CanRelease(ReleaseContext) bool
}

type SessionPolicy struct{}

func (SessionPolicy) CanRelease(ctx ReleaseContext) bool {
	return ctx.SessionClosed &&
		!ctx.Closing &&
		!ctx.Opaque
}

type TransactionPolicy struct{}

func (TransactionPolicy) CanRelease(ctx ReleaseContext) bool {
	return ctx.ReadyForQuery &&
		ctx.TransactionStatus == 'I' &&
		!ctx.Closing &&
		!ctx.Opaque
}

func NewPolicy(mode Mode) Policy {
	switch mode {
	case SessionPooling:
		return SessionPolicy{}
	case TransactionPooling:
		return TransactionPolicy{}
	default:
		return nil
	}
}
