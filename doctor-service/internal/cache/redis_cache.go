package cache

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/1mmka/ap2/doctor-service/internal/model"
	"github.com/redis/go-redis/v9"
)

type DoctorCache interface {
	GetDoctor(ctx context.Context, id string) (*model.Doctor, error)
	SetDoctor(ctx context.Context, d *model.Doctor) error
	GetDoctorList(ctx context.Context) ([]*model.Doctor, error)
	SetDoctorList(ctx context.Context, doctors []*model.Doctor) error
	InvalidateDoctorList(ctx context.Context) error
}

type RedisDoctorCache struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRedisDoctorCache(client *redis.Client, ttl time.Duration) *RedisDoctorCache {
	return &RedisDoctorCache{client: client, ttl: ttl}
}

func (c *RedisDoctorCache) GetDoctor(ctx context.Context, id string) (*model.Doctor, error) {
	key := "doctor:" + id
	val, err := c.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var d model.Doctor
	if err := json.Unmarshal([]byte(val), &d); err != nil {
		return nil, err
	}
	return &d, nil
}

func (c *RedisDoctorCache) SetDoctor(ctx context.Context, d *model.Doctor) error {
	key := "doctor:" + d.ID
	data, err := json.Marshal(d)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, key, data, c.ttl).Err()
}

func (c *RedisDoctorCache) GetDoctorList(ctx context.Context) ([]*model.Doctor, error) {
	val, err := c.client.Get(ctx, "doctors:list").Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var doctors []*model.Doctor
	if err := json.Unmarshal([]byte(val), &doctors); err != nil {
		return nil, err
	}
	return doctors, nil
}

func (c *RedisDoctorCache) SetDoctorList(ctx context.Context, doctors []*model.Doctor) error {
	data, err := json.Marshal(doctors)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, "doctors:list", data, c.ttl).Err()
}

func (c *RedisDoctorCache) InvalidateDoctorList(ctx context.Context) error {
	return c.client.Del(ctx, "doctors:list").Err()
}

type NoopDoctorCache struct{}

func (c *NoopDoctorCache) GetDoctor(ctx context.Context, id string) (*model.Doctor, error) {
	return nil, nil
}
func (c *NoopDoctorCache) SetDoctor(ctx context.Context, d *model.Doctor) error {
	log.Printf("WARNING: cache unavailable, skipping SetDoctor for %s", d.ID)
	return nil
}
func (c *NoopDoctorCache) GetDoctorList(ctx context.Context) ([]*model.Doctor, error) {
	return nil, nil
}
func (c *NoopDoctorCache) SetDoctorList(ctx context.Context, doctors []*model.Doctor) error {
	return nil
}
func (c *NoopDoctorCache) InvalidateDoctorList(ctx context.Context) error {
	return nil
}
