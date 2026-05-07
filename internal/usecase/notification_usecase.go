package usecase

import (
	"Notification/internal/domain"
	"fmt"
	"log"
	"sync"
)

type NotificationUseCase struct {
	processedIDs map[string]struct{}
	mu           sync.Mutex
}

func NewNotificationUseCase() *NotificationUseCase {
	return &NotificationUseCase{
		processedIDs: make(map[string]struct{}),
	}
}

func (uc *NotificationUseCase) Handle(event domain.PaymentEvent) (sent bool, err error) {
	uc.mu.Lock()
	defer uc.mu.Unlock()

	if _, seen := uc.processedIDs[event.MessageID]; seen {
		log.Printf("[Notification] DUPLICATE detected — skipping message_id=%s", event.MessageID)
		return false, nil
	}

	amountDollars := event.Amount / 100.0
	log.Printf(
		"[Notification] Sent email to %s for Order #%s. Amount: $%.2f",
		event.CustomerEmail,
		event.OrderID,
		amountDollars,
	)

	if event.CustomerEmail == "" || event.OrderID == "" {
		return false, fmt.Errorf("invalid event: missing required fields")
	}

	uc.processedIDs[event.MessageID] = struct{}{}
	return true, nil
}
