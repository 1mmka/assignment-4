package cache

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/1mmka/ap2/appointment-service/internal/model"
	"github.com/redis/go-redis/v9"
)

type AppointmentCache interface {
	GetAppointment(ctx context.Context, id string) (*model.Appointment, error)
	SetAppointment(ctx context.Context, a *model.Appointment) error
	GetAppointmentList(ctx context.Context) ([]*model.Appointment, error)
	SetAppointmentList(ctx context.Context, list []*model.Appointment) error
	InvalidateAppointment(ctx context.Context, id string) error
	InvalidateAppointmentList(ctx context.Context) error
}

type RedisAppointmentCache struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRedisAppointmentCache(client *redis.Client, ttl time.Duration) *RedisAppointmentCache {
	return &RedisAppointmentCache{client: client, ttl: ttl}
}

func (c *RedisAppointmentCache) GetAppointment(ctx context.Context, id string) (*model.Appointment, error) {
	val, err := c.client.Get(ctx, "appointment:"+id).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var a model.Appointment
	if err := json.Unmarshal([]byte(val), &a); err != nil {
		return nil, err
	}
	return &a, nil
}

func (c *RedisAppointmentCache) SetAppointment(ctx context.Context, a *model.Appointment) error {
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, "appointment:"+a.ID, data, c.ttl).Err()
}

func (c *RedisAppointmentCache) GetAppointmentList(ctx context.Context) ([]*model.Appointment, error) {
	val, err := c.client.Get(ctx, "appointments:list").Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var list []*model.Appointment
	if err := json.Unmarshal([]byte(val), &list); err != nil {
		return nil, err
	}
	return list, nil
}

func (c *RedisAppointmentCache) SetAppointmentList(ctx context.Context, list []*model.Appointment) error {
	data, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, "appointments:list", data, c.ttl).Err()
}

func (c *RedisAppointmentCache) InvalidateAppointment(ctx context.Context, id string) error {
	return c.client.Del(ctx, "appointment:"+id).Err()
}

func (c *RedisAppointmentCache) InvalidateAppointmentList(ctx context.Context) error {
	return c.client.Del(ctx, "appointments:list").Err()
}

type NoopAppointmentCache struct{}

func (c *NoopAppointmentCache) GetAppointment(ctx context.Context, id string) (*model.Appointment, error) {
	return nil, nil
}
func (c *NoopAppointmentCache) SetAppointment(ctx context.Context, a *model.Appointment) error {
	log.Printf("WARNING: cache unavailable, skipping SetAppointment for %s", a.ID)
	return nil
}
func (c *NoopAppointmentCache) GetAppointmentList(ctx context.Context) ([]*model.Appointment, error) {
	return nil, nil
}
func (c *NoopAppointmentCache) SetAppointmentList(ctx context.Context, list []*model.Appointment) error {
	return nil
}
func (c *NoopAppointmentCache) InvalidateAppointment(ctx context.Context, id string) error {
	return nil
}
func (c *NoopAppointmentCache) InvalidateAppointmentList(ctx context.Context) error {
	return nil
}
