package cache

import (
	"context"
	"fmt"
	"sync"
	"wb/internal/models"
)

type InMemoryCache struct {
	mu      sync.Mutex
	storage map[string]models.Order
}

func NewInMemoryCache() *InMemoryCache {
	return &InMemoryCache{
		mu:      sync.Mutex{},
		storage: make(map[string]models.Order),
	}
}
func (c *InMemoryCache) GetOrderByID(ctx context.Context, orderID string) (models.Order, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	order, ok := c.storage[orderID]
	if !ok {
		return models.Order{}, fmt.Errorf("InMemoryCache problem: no such element in storage")
	}
	return order, nil
}
func (c *InMemoryCache) GetOrderAll(ctx context.Context) ([]models.Order, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var orders []models.Order
	for _, order := range c.storage {
		orders = append(orders, order)
	}
	return orders, nil

}
func (c *InMemoryCache) Append(ctx context.Context, order models.Order) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if order.OrderUID == "" {
		return fmt.Errorf("InMemoryCache problem: order UID is empty")
	}
	if _, exists := c.storage[order.OrderUID]; !exists {
		c.storage[order.OrderUID] = order
	}
	return nil
}
