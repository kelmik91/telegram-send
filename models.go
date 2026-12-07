package telegramcrm

import "time"

const (
	AccountStatusPendingCode      = "pending_code"
	AccountStatusPasswordRequired = "password_required"
	AccountStatusActive           = "active"
	AccountStatusError            = "error"

	MessageStatusQueued  = "queued"
	MessageStatusSending = "sending"
	MessageStatusRetry   = "retry"
	MessageStatusSent    = "sent"
	MessageStatusFailed  = "failed"
)

// TelegramAccount stores the session for one Telegram user account.
// SessionData and PhoneCodeHash are deliberately excluded from JSON responses.
type TelegramAccount struct {
	ID uint `gorm:"primaryKey" json:"id"`

	Phone         string `gorm:"size:32;not null;uniqueIndex" json:"phone"`
	Status        string `gorm:"size:32;not null;index" json:"status"`
	PhoneCodeHash string `gorm:"size:255" json:"-"`
	SessionData   []byte `gorm:"type:bytea" json:"-"`
	LastError     string `gorm:"type:text" json:"last_error,omitempty"`

	DeliveryType string `gorm:"-" json:"delivery_type,omitempty"`
	NextType     string `gorm:"-" json:"next_type,omitempty"`
	Timeout      int    `gorm:"-" json:"timeout_seconds,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// TelegramContact is a per-account peer cache. A Telegram user ID alone is not
// enough to address most users through MTProto; AccessHash must also be kept.
type TelegramContact struct {
	ID uint `gorm:"primaryKey" json:"id"`

	AccountID uint   `gorm:"not null;uniqueIndex:ux_telegram_contact_account_phone,priority:1;index" json:"account_id"`
	Phone     string `gorm:"size:32;not null;uniqueIndex:ux_telegram_contact_account_phone,priority:2" json:"phone"`

	TelegramUserID int64      `gorm:"not null;default:0" json:"telegram_user_id,omitempty"`
	AccessHash     int64      `gorm:"not null;default:0" json:"-"`
	Username       string     `gorm:"size:255" json:"username,omitempty"`
	ResolvedAt     *time.Time `json:"resolved_at,omitempty"`
	LastError      string     `gorm:"type:text" json:"last_error,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// TelegramMessage is a durable outbox row and send audit record.
// RandomID is generated once and reused for every retry, helping Telegram
// deduplicate repeated messages when a network error occurs after acceptance.
type TelegramMessage struct {
	ID uint `gorm:"primaryKey" json:"id"`

	AccountID uint   `gorm:"not null;index;uniqueIndex:ux_telegram_message_account_idempotency,priority:1" json:"account_id"`
	Phone     string `gorm:"size:32;not null;index" json:"phone"`
	Text      string `gorm:"type:text;not null" json:"text"`
	RandomID  int64  `gorm:"not null;uniqueIndex" json:"-"`

	// Optional CRM event key. NULL is allowed for ordinary messages.
	IdempotencyKey *string `gorm:"size:128;uniqueIndex:ux_telegram_message_account_idempotency,priority:2" json:"-"`

	Status        string     `gorm:"size:32;not null;index" json:"status"`
	Attempts      int        `gorm:"not null;default:0" json:"attempts"`
	NextAttemptAt *time.Time `gorm:"index" json:"next_attempt_at,omitempty"`
	SentAt        *time.Time `json:"sent_at,omitempty"`
	LastError     string     `gorm:"type:text" json:"last_error,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
