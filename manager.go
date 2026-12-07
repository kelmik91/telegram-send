package telegramcrm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	gotdcrypto "github.com/gotd/td/crypto"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const phoneResolveMinInterval = 3 * time.Second

type clientAttempt struct {
	client *telegram.Client
	ready  chan struct{}
	done   chan struct{}
	err    error // written before done is closed
}

type managedClient struct {
	accountID uint
	ctx       context.Context
	cancel    context.CancelFunc

	mu      sync.RWMutex
	current *clientAttempt

	sendMu      sync.Mutex
	resolveMu   sync.Mutex
	lastResolve time.Time
}

// Manager owns long-lived gotd clients and the durable outbox workers.
type Manager struct {
	service *Service

	mu      sync.RWMutex
	clients map[uint]*managedClient
	ctx     context.Context

	workerCount int
}

func newManager(service *Service) *Manager {
	return &Manager{
		service:     service,
		clients:     make(map[uint]*managedClient),
		workerCount: 4,
	}
}

func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	if m.ctx != nil && m.ctx.Err() == nil {
		m.mu.Unlock()
		return nil
	}
	m.ctx = ctx
	m.mu.Unlock()

	var accounts []TelegramAccount
	if err := m.service.db.WithContext(ctx).
		Where("status = ?", AccountStatusActive).
		Find(&accounts).Error; err != nil {
		return fmt.Errorf("load telegram accounts: %w", err)
	}
	for i := range accounts {
		if err := m.startAccount(accounts[i].ID); err != nil {
			log.Printf("telegram: start account %d: %v", accounts[i].ID, err)
		}
	}

	// Resume messages left in sending state by a previous process crash.
	staleAt := time.Now().Add(-15 * time.Minute)
	_ = m.service.db.WithContext(ctx).Model(&TelegramMessage{}).
		Where("status = ? AND updated_at < ?", MessageStatusSending, staleAt).
		Updates(map[string]any{"status": MessageStatusRetry, "next_attempt_at": time.Now(), "last_error": "recovered stale in-flight message after restart"}).Error

	go m.reconcileLoop(ctx)
	for i := 0; i < m.workerCount; i++ {
		go m.outboxWorker(ctx)
	}
	return nil
}

func (m *Manager) reconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var accounts []TelegramAccount
			if err := m.service.db.WithContext(ctx).
				Where("status = ?", AccountStatusActive).
				Find(&accounts).Error; err != nil {
				log.Printf("telegram: reconcile accounts: %v", err)
				continue
			}
			for i := range accounts {
				if err := m.startAccount(accounts[i].ID); err != nil {
					log.Printf("telegram: ensure account %d: %v", accounts[i].ID, err)
				}
			}
		}
	}
}

func (m *Manager) startAccount(accountID uint) error {
	m.mu.Lock()
	ctx := m.ctx
	if ctx == nil || ctx.Err() != nil {
		m.mu.Unlock()
		return ErrServiceNotStarted
	}
	if _, exists := m.clients[accountID]; exists {
		m.mu.Unlock()
		return nil
	}
	clientCtx, cancel := context.WithCancel(ctx)
	managed := &managedClient{accountID: accountID, ctx: clientCtx, cancel: cancel}
	m.clients[accountID] = managed
	m.mu.Unlock()

	go m.runManagedClient(managed)
	return nil
}

func (m *Manager) runManagedClient(managed *managedClient) {
	defer func() {
		m.mu.Lock()
		if current, ok := m.clients[managed.accountID]; ok && current == managed {
			delete(m.clients, managed.accountID)
		}
		m.mu.Unlock()
	}()

	for {
		if managed.ctx.Err() != nil {
			return
		}

		client := telegram.NewClient(m.service.appID, m.service.appHash, telegram.Options{
			SessionStorage: &DBSessionStorage{DB: m.service.db, AccountID: managed.accountID},
			NoUpdates:      true,
		})
		attempt := &clientAttempt{client: client, ready: make(chan struct{}), done: make(chan struct{})}
		managed.mu.Lock()
		managed.current = attempt
		managed.mu.Unlock()

		err := client.Run(managed.ctx, func(runCtx context.Context) error {
			status, statusErr := client.Auth().Status(runCtx)
			if statusErr != nil {
				if auth.IsUnauthorized(statusErr) {
					_ = m.service.markAccountStatus(runCtx, managed.accountID, AccountStatusError, statusErr.Error())
					return ErrAccountUnauthorized
				}
				return statusErr
			}
			if !status.Authorized {
				_ = m.service.markAccountStatus(runCtx, managed.accountID, AccountStatusError, ErrAccountUnauthorized.Error())
				return ErrAccountUnauthorized
			}
			close(attempt.ready)
			<-runCtx.Done()
			return runCtx.Err()
		})
		attempt.err = err
		close(attempt.done)

		if managed.ctx.Err() != nil {
			return
		}
		if errors.Is(err, ErrAccountUnauthorized) {
			return
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("telegram: client %d stopped; reconnecting: %v", managed.accountID, err)
		}

		timer := time.NewTimer(5 * time.Second)
		select {
		case <-managed.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (m *Manager) stopAccount(accountID uint) error {
	m.mu.Lock()
	managed, ok := m.clients[accountID]
	if ok {
		delete(m.clients, accountID)
	}
	m.mu.Unlock()
	if ok {
		managed.cancel()
	}
	return nil
}

func (m *Manager) getReadyClient(ctx context.Context, accountID uint) (*managedClient, *clientAttempt, error) {
	m.mu.RLock()
	managed, ok := m.clients[accountID]
	m.mu.RUnlock()
	if !ok {
		return nil, nil, fmt.Errorf("telegram client for account %d is not running", accountID)
	}

	managed.mu.RLock()
	attempt := managed.current
	managed.mu.RUnlock()
	if attempt == nil {
		return nil, nil, fmt.Errorf("telegram client for account %d is starting", accountID)
	}

	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-attempt.done:
		return nil, nil, clientAttemptError(attempt)
	case <-attempt.ready:
		select {
		case <-attempt.done:
			return nil, nil, clientAttemptError(attempt)
		default:
			return managed, attempt, nil
		}
	}
}

func clientAttemptError(attempt *clientAttempt) error {
	if attempt.err != nil {
		return fmt.Errorf("telegram client is not ready: %w", attempt.err)
	}
	return errors.New("telegram client stopped before becoming ready")
}

func (m *Manager) resolveContact(ctx context.Context, managed *managedClient, attempt *clientAttempt, phone string) (*tg.InputPeerUser, error) {
	var contact TelegramContact
	err := m.service.db.WithContext(ctx).
		Where("account_id = ? AND phone = ?", managed.accountID, phone).
		First(&contact).Error
	if err == nil && contact.TelegramUserID != 0 && contact.AccessHash != 0 {
		return &tg.InputPeerUser{UserID: contact.TelegramUserID, AccessHash: contact.AccessHash}, nil
	}
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}

	if err := managed.waitResolveSlot(ctx); err != nil {
		return nil, err
	}
	resolved, err := attempt.client.API().ContactsResolvePhone(ctx, phone)
	if err != nil {
		_ = m.storeContactFailure(ctx, managed.accountID, phone, err.Error())
		return nil, err
	}

	var resolvedUser *tg.User
	for _, item := range resolved.Users {
		if user, ok := item.(*tg.User); ok && user.ID != 0 && user.AccessHash != 0 {
			resolvedUser = user
			break
		}
	}
	if resolvedUser == nil {
		err = errors.New("telegram did not return a usable user for this phone; the user may be undiscoverable by phone")
		_ = m.storeContactFailure(ctx, managed.accountID, phone, err.Error())
		return nil, err
	}

	now := time.Now()
	contact = TelegramContact{
		AccountID:      managed.accountID,
		Phone:          phone,
		TelegramUserID: resolvedUser.ID,
		AccessHash:     resolvedUser.AccessHash,
		Username:       resolvedUser.Username,
		ResolvedAt:     &now,
	}
	if err := m.service.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "account_id"}, {Name: "phone"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"telegram_user_id", "access_hash", "username", "resolved_at", "last_error", "updated_at",
		}),
	}).Create(&contact).Error; err != nil {
		return nil, err
	}

	return &tg.InputPeerUser{UserID: resolvedUser.ID, AccessHash: resolvedUser.AccessHash}, nil
}

func (c *managedClient) waitResolveSlot(ctx context.Context) error {
	c.resolveMu.Lock()
	defer c.resolveMu.Unlock()
	if !c.lastResolve.IsZero() {
		wait := time.Until(c.lastResolve.Add(phoneResolveMinInterval))
		if wait > 0 {
			timer := time.NewTimer(wait)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	c.lastResolve = time.Now()
	return nil
}

func (m *Manager) storeContactFailure(ctx context.Context, accountID uint, phone, message string) error {
	contact := TelegramContact{AccountID: accountID, Phone: phone, LastError: message}
	return m.service.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "account_id"}, {Name: "phone"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"telegram_user_id", "access_hash", "username", "resolved_at", "last_error", "updated_at",
		}),
	}).Create(&contact).Error
}

func (m *Manager) sendMessage(ctx context.Context, row *TelegramMessage) error {
	managed, attempt, err := m.getReadyClient(ctx, row.AccountID)
	if err != nil {
		return err
	}

	// Serialize sends per account and re-check that this attempt has not stopped.
	managed.sendMu.Lock()
	defer managed.sendMu.Unlock()
	select {
	case <-attempt.done:
		return clientAttemptError(attempt)
	default:
	}

	phone, err := normalizePhone(row.Phone)
	if err != nil {
		return err
	}
	peer, err := m.resolveContact(ctx, managed, attempt, phone)
	if err != nil {
		return err
	}

	if row.RandomID == 0 {
		id, err := gotdcrypto.RandInt64(gotdcrypto.DefaultRand())
		if err != nil {
			return fmt.Errorf("generate message random_id: %w", err)
		}
		row.RandomID = id
		if err := m.service.db.WithContext(ctx).Model(&TelegramMessage{}).Where("id = ?", row.ID).Update("random_id", id).Error; err != nil {
			return err
		}
	}

	_, err = attempt.client.API().MessagesSendMessage(ctx, &tg.MessagesSendMessageRequest{
		Peer:     peer,
		Message:  row.Text,
		RandomID: row.RandomID,
	})
	if err != nil {
		return fmt.Errorf("telegram send message: %w", err)
	}
	return nil
}

func (m *Manager) outboxWorker(ctx context.Context) {
	idle := time.NewTicker(m.service.pollInterval)
	defer idle.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		row, err := m.service.claimNextMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("telegram: claim outbox message: %v", err)
			select {
			case <-ctx.Done():
				return
			case <-idle.C:
			}
			continue
		}
		if row == nil {
			select {
			case <-ctx.Done():
				return
			case <-idle.C:
			}
			continue
		}
		m.service.processOutboxMessage(ctx, row)
	}
}
