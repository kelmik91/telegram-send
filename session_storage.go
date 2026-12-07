package telegramcrm

import (
	"context"

	"github.com/gotd/td/session"
	"gorm.io/gorm"
)

// DBSessionStorage persists gotd's serialized session in PostgreSQL.
// A Telegram session is equivalent to a login credential: restrict DB access
// and encrypt storage/backups at rest in production.
type DBSessionStorage struct {
	DB        *gorm.DB
	AccountID uint
}

func (s *DBSessionStorage) LoadSession(ctx context.Context) ([]byte, error) {
	var account TelegramAccount
	if err := s.DB.WithContext(ctx).
		Select("id", "session_data").
		First(&account, s.AccountID).Error; err != nil {
		return nil, err
	}

	if len(account.SessionData) == 0 {
		return nil, nil
	}

	data := make([]byte, len(account.SessionData))
	copy(data, account.SessionData)
	return data, nil
}

func (s *DBSessionStorage) StoreSession(ctx context.Context, data []byte) error {
	return s.DB.WithContext(ctx).
		Model(&TelegramAccount{}).
		Where("id = ?", s.AccountID).
		Update("session_data", data).Error
}

var _ session.Storage = (*DBSessionStorage)(nil)
