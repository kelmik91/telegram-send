package telegramcrm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/telegram"
	"gorm.io/gorm"
)

var (
	ErrServiceNotStarted   = errors.New("telegram service is not started")
	ErrAccountNotActive    = errors.New("telegram account is not active")
	ErrAccountUnauthorized = errors.New("telegram account session is not authorized")
)

var e164Pattern = regexp.MustCompile(`^\+[1-9][0-9]{6,14}$`)

// Service is the entry point for the CRM integration.
type Service struct {
	db      *gorm.DB
	appID   int
	appHash string

	manager *Manager

	pollInterval time.Duration
	maxAttempts  int

	lifecycleMu sync.Mutex
	started     bool
	runCtx      context.Context
	cancel      context.CancelFunc
}

// NewService creates the Telegram service. appID/appHash come from my.telegram.org/apps.
func NewService(db *gorm.DB, appID int, appHash string) *Service {
	s := &Service{
		db:           db,
		appID:        appID,
		appHash:      strings.TrimSpace(appHash),
		pollInterval: time.Second,
		maxAttempts:  5,
	}
	s.manager = newManager(s)
	return s
}

// AutoMigrate creates or updates the Telegram integration tables.
// For production deployments, consider replacing AutoMigrate with versioned migrations.
func (s *Service) AutoMigrate(ctx context.Context) error {
	if s.db == nil {
		return errors.New("telegram: db is nil")
	}
	return s.db.WithContext(ctx).AutoMigrate(
		&TelegramAccount{},
		&TelegramContact{},
		&TelegramMessage{},
	)
}

// Start restores connected accounts and starts reconciliation and outbox workers.
// Keep the supplied context alive for the lifetime of the CRM process.
func (s *Service) Start(parent context.Context) error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.started {
		return nil
	}
	if s.db == nil {
		return errors.New("telegram: db is nil")
	}
	if s.appID <= 0 || s.appHash == "" {
		return errors.New("telegram: api_id and api_hash are required")
	}
	if parent == nil {
		return errors.New("telegram: parent context is nil")
	}
	if err := s.AutoMigrate(parent); err != nil {
		return fmt.Errorf("telegram auto migrate: %w", err)
	}

	ctx, cancel := context.WithCancel(parent)
	s.runCtx = ctx
	s.cancel = cancel
	if err := s.manager.Start(ctx); err != nil {
		cancel()
		return err
	}
	s.started = true
	return nil
}

// Stop stops client supervisors and background workers. Calling it more than once is safe.
func (s *Service) Stop() {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	s.runCtx = nil
	s.started = false
}

func (s *Service) isStarted() bool {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	return s.started && s.runCtx != nil && s.runCtx.Err() == nil
}

// PreparePhoneForSMS возвращает телефон в формате "+7xxxxxxxxxx"
func preparePhoneForSMS(p string) string {
	pClean := clearPhone(p)

	// Проверка на достаточную длину после очистки
	if len(pClean) < 10 {
		return ""
	}

	s := createPhoneFormated(pClean, "+7%s%s%s%s")
	return s
}
func clearPhone(p string) string {
	pClean := strings.ReplaceAll(p, " ", "")
	pClean = strings.ReplaceAll(pClean, "(", "")
	pClean = strings.ReplaceAll(pClean, ")", "")
	pClean = strings.ReplaceAll(pClean, "-", "")
	pClean = strings.ReplaceAll(pClean, "_", "")

	return pClean
}

func createPhoneFormated(pClean string, format string) string {
	return fmt.Sprintf(
		format,
		pClean[len(pClean)-10:len(pClean)-7],
		pClean[len(pClean)-7:len(pClean)-4],
		pClean[len(pClean)-4:len(pClean)-2],
		pClean[len(pClean)-2:],
	)
}

func normalizePhone(phone string) (string, error) {
	phone = strings.TrimSpace(phone)
	phone = preparePhoneForSMS(phone)
	if !e164Pattern.MatchString(phone) {
		return "", errors.New("phone must be in international E.164 format, for example +79991234567")
	}
	return phone, nil
}

func (s *Service) withTempClient(ctx context.Context, accountID uint, fn func(context.Context, *telegram.Client) error) error {
	client := telegram.NewClient(s.appID, s.appHash, telegram.Options{
		SessionStorage: &DBSessionStorage{DB: s.db, AccountID: accountID},
		NoUpdates:      true,
	})
	return client.Run(ctx, func(runCtx context.Context) error {
		return fn(runCtx, client)
	})
}

func (s *Service) getAccount(ctx context.Context, accountID uint) (*TelegramAccount, error) {
	var account TelegramAccount
	if err := s.db.WithContext(ctx).First(&account, accountID).Error; err != nil {
		return nil, err
	}
	return &account, nil
}

func (s *Service) ListAccounts(ctx context.Context) ([]TelegramAccount, error) {
	var accounts []TelegramAccount
	if err := s.db.WithContext(ctx).Order("id DESC").Find(&accounts).Error; err != nil {
		return nil, err
	}
	return accounts, nil
}

func (s *Service) markAccountStatus(ctx context.Context, id uint, status, lastError string) error {
	return s.db.WithContext(ctx).Model(&TelegramAccount{}).Where("id = ?", id).Updates(map[string]any{
		"status":     status,
		"last_error": lastError,
	}).Error
}

// Handler returns a standard net/http handler. With chi, mount it under /api using:
// r.Mount("/api", http.StripPrefix("/api", telegramService.Handler()))
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	s.RegisterHTTP(mux)
	return mux
}
