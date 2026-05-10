package usecase

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/1mmka/ap2/appointment-service/internal/model"
	"github.com/1mmka/ap2/appointment-service/internal/repository"
	"github.com/google/uuid"
)

type DoctorClient interface {
	CheckDoctorExists(ctx context.Context, doctorID string) (bool, error)
}

type EventPublisher interface {
	PublishAppointmentCreated(id, title, doctorID, status string)
	PublishAppointmentStatusUpdated(id, oldStatus, newStatus string)
}

type AppointmentCache interface {
	GetAppointment(ctx context.Context, id string) (*model.Appointment, error)
	SetAppointment(ctx context.Context, a *model.Appointment) error
	GetAppointmentList(ctx context.Context) ([]*model.Appointment, error)
	SetAppointmentList(ctx context.Context, list []*model.Appointment) error
	InvalidateAppointment(ctx context.Context, id string) error
	InvalidateAppointmentList(ctx context.Context) error
}

type AppointmentUseCase struct {
	repo         repository.AppointmentRepository
	doctorClient DoctorClient
	publisher    EventPublisher
	cache        AppointmentCache
}

func NewAppointmentUseCase(r repository.AppointmentRepository, c DoctorClient, p EventPublisher, ac AppointmentCache) *AppointmentUseCase {
	return &AppointmentUseCase{repo: r, doctorClient: c, publisher: p, cache: ac}
}

func (u *AppointmentUseCase) Create(ctx context.Context, title, desc, doctorID string) (*model.Appointment, error) {
	exists, err := u.doctorClient.CheckDoctorExists(ctx, doctorID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, errors.New("doctor not found: cannot create appointment")
	}

	app := &model.Appointment{
		ID:          uuid.New().String(),
		Title:       title,
		Description: desc,
		DoctorID:    doctorID,
		Status:      model.StatusNew,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}

	if err := u.repo.Create(ctx, app); err != nil {
		return nil, err
	}

	if err := u.cache.InvalidateAppointmentList(ctx); err != nil {
		log.Printf("cache: failed to invalidate appointments:list: %v", err)
	}

	u.publisher.PublishAppointmentCreated(app.ID, app.Title, app.DoctorID, string(app.Status))

	return app, nil
}

func (u *AppointmentUseCase) GetByID(ctx context.Context, id string) (*model.Appointment, error) {
	cached, err := u.cache.GetAppointment(ctx, id)
	if err != nil {
		log.Printf("cache: failed to get appointment %s: %v", id, err)
	}
	if cached != nil {
		log.Printf("cache: HIT for appointment:%s", id)
		return cached, nil
	}

	log.Printf("cache: MISS for appointment:%s", id)
	a, err := u.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}

	if err := u.cache.SetAppointment(ctx, a); err != nil {
		log.Printf("cache: failed to set appointment %s: %v", id, err)
	}

	return a, nil
}

func (u *AppointmentUseCase) GetAll(ctx context.Context) ([]*model.Appointment, error) {
	cached, err := u.cache.GetAppointmentList(ctx)
	if err != nil {
		log.Printf("cache: failed to get appointments:list: %v", err)
	}
	if cached != nil {
		log.Printf("cache: HIT for appointments:list")
		return cached, nil
	}

	log.Printf("cache: MISS for appointments:list")
	list, err := u.repo.ListAll(ctx)
	if err != nil {
		return nil, err
	}

	if err := u.cache.SetAppointmentList(ctx, list); err != nil {
		log.Printf("cache: failed to set appointments:list: %v", err)
	}

	return list, nil
}

func (u *AppointmentUseCase) UpdateStatus(ctx context.Context, id string, newStatus model.Status) (*model.Appointment, error) {
	app, err := u.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}

	if app.Status == model.StatusDone && newStatus == model.StatusNew {
		return nil, errors.New("cannot revert status from done to new")
	}

	oldStatus := app.Status
	app.Status = newStatus
	app.UpdatedAt = time.Now()

	if err := u.repo.Update(ctx, app); err != nil {
		return nil, err
	}

	if err := u.cache.SetAppointment(ctx, app); err != nil {
		log.Printf("cache: failed to update appointment %s: %v", id, err)
	}
	if err := u.cache.InvalidateAppointmentList(ctx); err != nil {
		log.Printf("cache: failed to invalidate appointments:list: %v", err)
	}

	u.publisher.PublishAppointmentStatusUpdated(app.ID, string(oldStatus), string(newStatus))

	return app, nil
}
