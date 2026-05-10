package usecase

import (
	"context"
	"log"

	"github.com/1mmka/ap2/doctor-service/internal/model"
	"github.com/google/uuid"
)

type DoctorRepository interface {
	Create(ctx context.Context, d *model.Doctor) (*model.Doctor, error)
	GetByID(ctx context.Context, id string) (*model.Doctor, error)
	ListAll(ctx context.Context) ([]*model.Doctor, error)
}

type EventPublisher interface {
	PublishDoctorCreated(id, fullName, specialization, email string)
}

type DoctorCache interface {
	GetDoctor(ctx context.Context, id string) (*model.Doctor, error)
	SetDoctor(ctx context.Context, d *model.Doctor) error
	GetDoctorList(ctx context.Context) ([]*model.Doctor, error)
	SetDoctorList(ctx context.Context, doctors []*model.Doctor) error
	InvalidateDoctorList(ctx context.Context) error
}

type DoctorUsecase interface {
	Create(ctx context.Context, d *model.Doctor) (*model.Doctor, error)
	GetByID(ctx context.Context, id string) (*model.Doctor, error)
	ListAll(ctx context.Context) ([]*model.Doctor, error)
}

type doctorUsecase struct {
	repo      DoctorRepository
	publisher EventPublisher
	cache     DoctorCache
}

func NewDoctorUsecase(r DoctorRepository, p EventPublisher, c DoctorCache) DoctorUsecase {
	return &doctorUsecase{repo: r, publisher: p, cache: c}
}

func (u *doctorUsecase) Create(ctx context.Context, d *model.Doctor) (*model.Doctor, error) {
	if d.ID == "" {
		d.ID = uuid.New().String()
	}

	created, err := u.repo.Create(ctx, d)
	if err != nil {
		return nil, err
	}

	if err := u.cache.InvalidateDoctorList(ctx); err != nil {
		log.Printf("cache: failed to invalidate doctors:list: %v", err)
	}

	u.publisher.PublishDoctorCreated(created.ID, created.FullName, created.Specialization, created.Email)

	return created, nil
}

func (u *doctorUsecase) GetByID(ctx context.Context, id string) (*model.Doctor, error) {
	cached, err := u.cache.GetDoctor(ctx, id)
	if err != nil {
		log.Printf("cache: failed to get doctor %s: %v", id, err)
	}
	if cached != nil {
		log.Printf("cache: HIT for doctor:%s", id)
		return cached, nil
	}

	log.Printf("cache: MISS for doctor:%s", id)
	d, err := u.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}

	if err := u.cache.SetDoctor(ctx, d); err != nil {
		log.Printf("cache: failed to set doctor %s: %v", id, err)
	}

	return d, nil
}

func (u *doctorUsecase) ListAll(ctx context.Context) ([]*model.Doctor, error) {
	cached, err := u.cache.GetDoctorList(ctx)
	if err != nil {
		log.Printf("cache: failed to get doctors:list: %v", err)
	}
	if cached != nil {
		log.Printf("cache: HIT for doctors:list")
		return cached, nil
	}

	log.Printf("cache: MISS for doctors:list")
	doctors, err := u.repo.ListAll(ctx)
	if err != nil {
		return nil, err
	}

	if err := u.cache.SetDoctorList(ctx, doctors); err != nil {
		log.Printf("cache: failed to set doctors:list: %v", err)
	}

	return doctors, nil
}
