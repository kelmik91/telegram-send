package telegramcrm

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	gotdcrypto "github.com/gotd/td/crypto"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var floodWaitPattern = regexp.MustCompile(`(?i)FLOOD_WAIT_([0-9]+)`)

// QueueMessage saves a notification to PostgreSQL. A worker sends it in the
// background and retries transient failures. idempotencyKey can be a CRM event
// identifier such as "appointment-reminder:task-123:2026-10-20T12:00".
func (s *Service) QueueMessage(ctx context.Context, accountID uint, rawPhone, text, idempotencyKey string) (*TelegramMessage, error) {
	phone, err := normalizePhone(rawPhone)
	if err != nil {
		return nil, err
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, errors.New("message text is empty")
	}
	if len(text) > 4096 {
		return nil, errors.New("message text exceeds Telegram's 4096 character limit")
	}
	if !s.isStarted() {
		return nil, ErrServiceNotStarted
	}

	account, err := s.getAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if account.Status != AccountStatusActive {
		return nil, ErrAccountNotActive
	}

	var key *string
	if idempotencyKey = strings.TrimSpace(idempotencyKey); idempotencyKey != "" {
		if len(idempotencyKey) > 128 {
			return nil, errors.New("idempotency_key must be 128 characters or fewer")
		}
		key = &idempotencyKey
		var existing TelegramMessage
		err := s.db.WithContext(ctx).
			Where("account_id = ? AND idempotency_key = ?", accountID, idempotencyKey).
			First(&existing).Error
		if err == nil {
			return &existing, nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, err
		}
	}

	randomID, err := gotdcrypto.RandInt64(gotdcrypto.DefaultRand())
	if err != nil {
		return nil, fmt.Errorf("generate telegram random_id: %w", err)
	}
	row := TelegramMessage{
		AccountID:      accountID,
		Phone:          phone,
		Text:           text,
		RandomID:       randomID,
		IdempotencyKey: key,
		Status:         MessageStatusQueued,
	}
	if err := s.db.WithContext(ctx).Create(&row).Error; err != nil {
		// Concurrent requests with the same idempotency key may race to insert.
		if key != nil {
			var existing TelegramMessage
			if findErr := s.db.WithContext(ctx).
				Where("account_id = ? AND idempotency_key = ?", accountID, *key).
				First(&existing).Error; findErr == nil {
				return &existing, nil
			}
		}
		return nil, err
	}
	return &row, nil
}

func (s *Service) GetMessage(ctx context.Context, id uint) (*TelegramMessage, error) {
	var row TelegramMessage
	if err := s.db.WithContext(ctx).First(&row, id).Error; err != nil {
		return nil, err
	}
	return &row, nil
}

func (s *Service) claimNextMessage(ctx context.Context) (*TelegramMessage, error) {
	var claimed *TelegramMessage
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row TelegramMessage
		err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("status IN ?", []string{MessageStatusQueued, MessageStatusRetry}).
			Where("(next_attempt_at IS NULL OR next_attempt_at <= ?)", time.Now()).
			Order("id ASC").
			First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}

		row.Status = MessageStatusSending
		row.Attempts++
		row.NextAttemptAt = nil
		if err := tx.Save(&row).Error; err != nil {
			return err
		}
		claimed = &row
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

func (s *Service) processOutboxMessage(ctx context.Context, row *TelegramMessage) {
	err := s.manager.sendMessage(ctx, row)
	if err == nil {
		now := time.Now()
		if updateErr := s.db.WithContext(ctx).Model(&TelegramMessage{}).Where("id = ?", row.ID).Updates(map[string]any{
			"status":          MessageStatusSent,
			"sent_at":         &now,
			"last_error":      "",
			"next_attempt_at": nil,
		}).Error; updateErr != nil {
			// The Telegram API may already have accepted the message. RandomID is kept
			// in the outbox row so that a subsequent retry reuses the same id.
			logError("mark telegram message sent", updateErr)
		}
		return
	}

	if ctx.Err() != nil {
		// Graceful shutdown: make the row available for the next process.
		_ = s.db.WithContext(context.Background()).Model(&TelegramMessage{}).Where("id = ?", row.ID).Updates(map[string]any{
			"status":          MessageStatusRetry,
			"next_attempt_at": time.Now(),
			"last_error":      err.Error(),
		}).Error
		return
	}

	var nextAttempt *time.Time
	status := MessageStatusFailed
	if row.Attempts < s.maxAttempts && isRetryableTelegramError(err) {
		delay := retryDelay(row.Attempts)
		if wait, ok := floodWaitDuration(err); ok {
			// Respect Telegram's server-provided wait; do not attempt to work around it.
			delay = wait + 2*time.Second
		}
		next := time.Now().Add(delay)
		nextAttempt = &next
		status = MessageStatusRetry
	}
	if updateErr := s.db.WithContext(ctx).Model(&TelegramMessage{}).Where("id = ?", row.ID).Updates(map[string]any{
		"status":          status,
		"next_attempt_at": nextAttempt,
		"last_error":      err.Error(),
	}).Error; updateErr != nil {
		logError("update telegram retry status", updateErr)
	}
}

func retryDelay(attempt int) time.Duration {
	switch attempt {
	case 1:
		return 30 * time.Second
	case 2:
		return 2 * time.Minute
	case 3:
		return 10 * time.Minute
	case 4:
		return 30 * time.Minute
	default:
		return time.Hour
	}
}

func floodWaitDuration(err error) (time.Duration, bool) {
	match := floodWaitPattern.FindStringSubmatch(err.Error())
	if len(match) != 2 {
		return 0, false
	}
	seconds, parseErr := strconv.Atoi(match[1])
	if parseErr != nil || seconds < 0 {
		return 0, false
	}
	return time.Duration(seconds) * time.Second, true
}

func isRetryableTelegramError(err error) bool {
	message := strings.ToUpper(err.Error())
	if _, ok := floodWaitDuration(err); ok {
		return true
	}
	permanent := []string{
		"PHONE_NOT_OCCUPIED",
		"PHONE_NUMBER_INVALID",
		"USER_PRIVACY_RESTRICTED",
		"UNDISCOVERABLE BY PHONE",
		"USER_NOT_MUTUAL_CONTACT",
		"USER_DEACTIVATED",
		"INPUT_USER_DEACTIVATED",
		"USER_ID_INVALID",
		"PEER_ID_INVALID",
		"PEER_FLOOD",
		"CHAT_WRITE_FORBIDDEN",
		"NOT RUNNING",
		"AUTH_KEY_UNREGISTERED",
		"AUTH_KEY_DUPLICATED",
	}
	for _, marker := range permanent {
		if strings.Contains(message, marker) {
			return false
		}
	}
	return true
}

func logError(action string, err error) {
	// Standard logger keeps this package free of a logging framework dependency.
	fmt.Printf("telegram: %s: %v\n", action, err)
}
