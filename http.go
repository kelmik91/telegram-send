package telegramcrm

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"gorm.io/gorm"
)

type requestCodeRequest struct {
	Phone string `json:"phone"`
}

type confirmCodeRequest struct {
	AccountID uint   `json:"account_id"`
	Code      string `json:"code"`
}

type confirmPasswordRequest struct {
	AccountID uint   `json:"account_id"`
	Password  string `json:"password"`
}

type sendMessageRequest struct {
	AccountID      uint   `json:"account_id"`
	Phone          string `json:"phone"`
	Text           string `json:"text"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

func (s *Service) RegisterHTTP(mux *http.ServeMux) {
	mux.HandleFunc("GET /telegram/accounts", s.HandleListAccounts)
	mux.HandleFunc("POST /telegram/accounts/request-code", s.HandleRequestCode)
	mux.HandleFunc("POST /telegram/accounts/confirm-code", s.HandleConfirmCode)
	mux.HandleFunc("POST /telegram/accounts/confirm-password", s.HandleConfirmPassword)
	mux.HandleFunc("DELETE /telegram/accounts/{id}", s.HandleDeleteAccount)
	mux.HandleFunc("POST /telegram/send", s.HandleSendMessage)
	mux.HandleFunc("GET /telegram/messages/{id}", s.HandleGetMessage)
}

func (s *Service) HandleListAccounts(w http.ResponseWriter, r *http.Request) {
	accounts, err := s.ListAccounts(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, accounts)
}

func (s *Service) HandleRequestCode(w http.ResponseWriter, r *http.Request) {
	var req requestCodeRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	account, err := s.RequestCode(r.Context(), req.Phone)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, account)
}

func (s *Service) HandleConfirmCode(w http.ResponseWriter, r *http.Request) {
	var req confirmCodeRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	account, err := s.ConfirmCode(r.Context(), req.AccountID, req.Code)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	status := http.StatusOK
	if account.Status == AccountStatusPasswordRequired {
		status = http.StatusAccepted
	}
	writeJSON(w, status, account)
}

func (s *Service) HandleConfirmPassword(w http.ResponseWriter, r *http.Request) {
	var req confirmPasswordRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	account, err := s.ConfirmPassword(r.Context(), req.AccountID, req.Password)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, account)
}

func (s *Service) HandleDeleteAccount(w http.ResponseWriter, r *http.Request) {
	id64, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id64 == 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid Telegram account id"))
		return
	}
	if err := s.DeleteAccount(r.Context(), uint(id64)); err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) HandleSendMessage(w http.ResponseWriter, r *http.Request) {
	var req sendMessageRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	row, err := s.QueueMessage(r.Context(), req.AccountID, req.Phone, req.Text, req.IdempotencyKey)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrAccountNotActive) || errors.Is(err, ErrServiceNotStarted) {
			status = http.StatusConflict
		}
		writeError(w, status, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"message_id": row.ID,
		"status":     row.Status,
	})
}

func (s *Service) HandleGetMessage(w http.ResponseWriter, r *http.Request) {
	id64, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id64 == 0 {
		writeError(w, http.StatusBadRequest, errors.New("invalid Telegram message id"))
		return
	}
	row, err := s.GetMessage(r.Context(), uint(id64))
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, row)
}

func decodeJSON(r *http.Request, target any) error {
	defer r.Body.Close()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	message := strings.TrimSpace(err.Error())
	writeJSON(w, status, map[string]string{"error": message})
}
