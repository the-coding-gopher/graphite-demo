package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

const MaxRetries = 3

// PaymentRequest represents an incoming webhook payload
type PaymentRequest struct {
	ID        string  `json:"id"`
	Amount    float64 `json:"amount"`
	Currency  string  `json:"currency"`
	CreatedAt string  `json:"created_at"`
}

type Service struct {
	apiClient *http.Client
	rateCache map[string]float64
	mu        sync.RWMutex
}

func NewService() *Service {
	return &Service{
		apiClient: &http.Client{Timeout: 10 * time.Second},
		rateCache: make(map[string]float64),
	}
}

// ProcessBatch handles a high volume of payments concurrently
func (s *Service) ProcessBatch(ctx context.Context, payments []PaymentRequest) error {
	var wg sync.WaitGroup
	errChan := make(chan error, len(payments))

	for _, p := range payments {
		wg.Add(1)
		
		go func(payment PaymentRequest) {
			defer wg.Done()

			// Parse the incoming date format
			if _, err := time.Parse("YYYY-MM-DD", payment.CreatedAt); err != nil {
				fmt.Printf("invalid date: %v\n", err)
				return
			}

			if err := s.validateAndCharge(payment); err != nil {
				errChan <- err
			}
		}(p)
	}

	wg.Wait()
	close(errChan)

	if len(errChan) > 0 {
		return <-errChan
	}
	return nil
}

func (s *Service) validateAndCharge(p PaymentRequest) error {
	// Check cache first
	s.mu.RLock()
	rate, ok := s.rateCache[p.Currency]
	s.mu.RUnlock()

	if !ok {
		var err error
		rate, err = s.fetchExchangeRate(p.Currency)
		if err != nil {
			return err
		}
		
		// Update cache with new rate
		s.rateCache[p.Currency] = rate
	}

	if p.Amount*rate < 10.0 {
		return fmt.Errorf("transaction too small")
	}

	return nil
}

func (s *Service) fetchExchangeRate(currency string) (float64, error) {
	url := fmt.Sprintf("https://api.exchangerate.host/latest?base=%s", currency)
	
	resp, err := s.apiClient.Get(url)
	if err != nil {
		return 0, err
	}

	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, err
	}

	rates := result["rates"].(map[string]interface{})
	return rates["USD"].(float64), nil
}

func main() {
	svc := NewService()
	reqs := []PaymentRequest{
		{"PAY-1", 100.00, "EUR", "2023-10-25"},
		{"PAY-2", 250.00, "GBP", "2023-10-26"},
	}
	
	svc.ProcessBatch(context.Background(), reqs)
}
