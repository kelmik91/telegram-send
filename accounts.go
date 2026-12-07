package telegramcrm

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	"gorm.io/gorm"
)

// RequestCode asks Telegram to send a login code and persists the phone_code_hash.
func (s *Service) RequestCode(ctx context.Context, rawPhone string) (*TelegramAccount, error) {
	if !s.isStarted() {
		return nil, ErrServiceNotStarted
	}
	phone, err := normalizePhone(rawPhone)
	if err != nil {
		return nil, err
	}

	var account TelegramAccount
	err = s.db.WithContext(ctx).Where("phone = ?", phone).First(&account).Error
	switch {
	case err == nil:
		if account.Status == AccountStatusActive {
			return nil, errors.New("this phone is already connected")
		}
		account.PhoneCodeHash = ""
		account.LastError = ""
		account.Status = AccountStatusPendingCode
		if err := s.db.WithContext(ctx).Save(&account).Error; err != nil {
			return nil, err
		}
	case errors.Is(err, gorm.ErrRecordNotFound):
		account = TelegramAccount{Phone: phone, Status: AccountStatusPendingCode}
		if err := s.db.WithContext(ctx).Create(&account).Error; err != nil {
			return nil, err
		}
	default:
		return nil, err
	}

	//var codeHash string
	//var autoAuthorized bool
	var (
		codeHash       string
		deliveryType   string
		nextType       string
		timeout        int
		autoAuthorized bool
	)
	err = s.withTempClient(ctx, account.ID, func(runCtx context.Context, client *telegram.Client) error {
		sent, err := client.Auth().SendCode(runCtx, phone, auth.SendCodeOptions{})
		if err != nil {
			return err
		}
		switch value := sent.(type) {
		case *tg.AuthSentCode:
			codeHash = value.PhoneCodeHash

			if codeHash == "" {
				return errors.New("telegram returned an empty phone code hash")
			}

			if value.Type == nil {
				return errors.New("telegram returned empty delivery type")
			}

			deliveryType = value.Type.TypeName()

			if value.NextType != nil {
				nextType = value.NextType.TypeName()
			}

			timeout = value.Timeout

			return nil
		case *tg.AuthSentCodeSuccess:
			// Rare auth-token flow where Telegram completes authorization immediately.
			autoAuthorized = true
			deliveryType = "already_authorized"
			return nil
		case *tg.AuthSentCodePaymentRequired:
			return fmt.Errorf("telegram requires paid authentication for this phone (currency=%s amount=%d)", value.Currency, value.Amount)
		default:
			return fmt.Errorf("unexpected telegram SendCode response type %T", sent)
		}
	})
	if err != nil {
		_ = s.markAccountStatus(ctx, account.ID, AccountStatusError, err.Error())
		return nil, err
	}

	if autoAuthorized {
		if err := s.markAccountStatus(ctx, account.ID, AccountStatusActive, ""); err != nil {
			return nil, err
		}
		if err := s.manager.startAccount(account.ID); err != nil {
			return nil, err
		}
		account.Status = AccountStatusActive
	} else {
		if err := s.db.WithContext(ctx).Model(&TelegramAccount{}).Where("id = ?", account.ID).Updates(map[string]any{
			"phone_code_hash": codeHash,
			"status":          AccountStatusPendingCode,
			"last_error":      "",
		}).Error; err != nil {
			return nil, err
		}
		account.Status = AccountStatusPendingCode
	}
	account.PhoneCodeHash = ""
	account.SessionData = nil
	account.LastError = ""
	account.DeliveryType = deliveryType
	account.NextType = nextType
	account.Timeout = timeout
	return &account, nil
}

// ConfirmCode completes the code-based login. On a 2FA account it returns an account
// with status password_required and nil error; call ConfirmPassword next.
func (s *Service) ConfirmCode(ctx context.Context, accountID uint, code string) (*TelegramAccount, error) {
	if !s.isStarted() {
		return nil, ErrServiceNotStarted
	}
	account, err := s.getAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if account.Status != AccountStatusPendingCode {
		return nil, fmt.Errorf("account %d is not waiting for a code", accountID)
	}
	if strings.TrimSpace(code) == "" || account.PhoneCodeHash == "" {
		return nil, errors.New("code and phone code hash are required; request a code first")
	}

	needsPassword := false
	err = s.withTempClient(ctx, accountID, func(runCtx context.Context, client *telegram.Client) error {
		_, signInErr := client.Auth().SignIn(runCtx, account.Phone, strings.TrimSpace(code), account.PhoneCodeHash)
		if errors.Is(signInErr, auth.ErrPasswordAuthNeeded) {
			needsPassword = true
			return nil
		}
		return signInErr
	})
	if err != nil {
		_ = s.db.WithContext(ctx).Model(&TelegramAccount{}).Where("id = ?", accountID).Update("last_error", err.Error()).Error
		return nil, err
	}

	if needsPassword {
		if err := s.db.WithContext(ctx).Model(&TelegramAccount{}).Where("id = ?", accountID).Updates(map[string]any{
			"status":          AccountStatusPasswordRequired,
			"phone_code_hash": "",
			"last_error":      "",
		}).Error; err != nil {
			return nil, err
		}
		account.Status = AccountStatusPasswordRequired
		account.LastError = ""
		account.PhoneCodeHash = ""
		return account, nil
	}

	if err := s.db.WithContext(ctx).Model(&TelegramAccount{}).Where("id = ?", accountID).Updates(map[string]any{
		"status":          AccountStatusActive,
		"phone_code_hash": "",
		"last_error":      "",
	}).Error; err != nil {
		return nil, err
	}
	if err := s.manager.startAccount(accountID); err != nil {
		return nil, err
	}
	account.Status = AccountStatusActive
	account.PhoneCodeHash = ""
	account.LastError = ""
	return account, nil
}

// ConfirmPassword completes login for an account protected by Telegram 2FA.
func (s *Service) ConfirmPassword(ctx context.Context, accountID uint, password string) (*TelegramAccount, error) {
	if !s.isStarted() {
		return nil, ErrServiceNotStarted
	}
	if password == "" {
		return nil, errors.New("password is required")
	}
	account, err := s.getAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if account.Status != AccountStatusPasswordRequired {
		return nil, fmt.Errorf("account %d is not waiting for a 2FA password", accountID)
	}

	err = s.withTempClient(ctx, accountID, func(runCtx context.Context, client *telegram.Client) error {
		_, err := client.Auth().Password(runCtx, password)
		return err
	})
	if err != nil {
		_ = s.db.WithContext(ctx).Model(&TelegramAccount{}).Where("id = ?", accountID).Update("last_error", err.Error()).Error
		return nil, err
	}

	if err := s.db.WithContext(ctx).Model(&TelegramAccount{}).Where("id = ?", accountID).Updates(map[string]any{
		"status":     AccountStatusActive,
		"last_error": "",
	}).Error; err != nil {
		return nil, err
	}
	if err := s.manager.startAccount(accountID); err != nil {
		return nil, err
	}
	account.Status = AccountStatusActive
	account.LastError = ""
	return account, nil
}

// DeleteAccount disconnects an account, removes its session and cached contacts,
// and keeps historical message rows for audit purposes.
func (s *Service) DeleteAccount(ctx context.Context, accountID uint) error {
	if err := s.manager.stopAccount(accountID); err != nil {
		return err
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("account_id = ?", accountID).Delete(&TelegramContact{}).Error; err != nil {
			return err
		}
		if err := tx.Model(&TelegramMessage{}).Where("account_id = ? AND status IN ?", accountID, []string{MessageStatusQueued, MessageStatusRetry, MessageStatusSending}).Updates(map[string]any{
			"status": MessageStatusFailed, "next_attempt_at": nil, "last_error": "Telegram account was deleted",
		}).Error; err != nil {
			return err
		}
		result := tx.Delete(&TelegramAccount{}, accountID)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}
		return nil
	})
}
